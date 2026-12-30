/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.broker.resourcegroup;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgs;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowableOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.FutureTask;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.qos.MonotonicClock;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.BytesAndMessagesCount;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupMonitoringClass;
import org.apache.pulsar.broker.resourcegroup.ResourceGroup.ResourceGroupRefTypes;
import org.apache.pulsar.broker.resources.NamespaceResources;
import org.apache.pulsar.broker.resources.PulsarResources;
import org.apache.pulsar.broker.resources.ResourceGroupResources;
import org.apache.pulsar.broker.resources.TenantResources;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.NamespaceName;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.awaitility.Awaitility;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * A resource group that a concurrent resourceGroupDelete has already half-deleted (limiter cleared, still in the
 * map) must not turn an update or a publish-rate read into a NullPointerException (issue #28365).
 * Registration and removal of the last reference must also be serialized with deletion (issue #29703).
 */
public class ResourceGroupConcurrentDeleteTest {
    private static final NamespaceName ORIGINAL_NAMESPACE = NamespaceName.get("tenant/namespace");

    @Test
    public void testResourceGroupUpdateDuringDeleteDoesNotThrowNpe() throws Exception {
        final String rgName = "rgConcurrentDelete-" + UUID.randomUUID();
        final ResourceGroupService rgs = newServiceWithMockedPulsar();
        try {
            rgs.resourceGroupCreate(rgName, newRGConfig());
            simulateDeleteWindow(rgs, rgName);
            assertThatThrownBy(() -> rgs.resourceGroupUpdate(rgName, newRGConfig()))
                    .as("update of a resource group that is being deleted")
                    .isInstanceOf(PulsarAdminException.class)
                    .hasMessageContaining("does not exist");
        } finally {
            rgs.close();
        }
    }

    @Test
    public void testGetPublishRateLimitersDuringDeleteDoesNotThrowNpe() throws Exception {
        final String rgName = "rgConcurrentDeleteRead-" + UUID.randomUUID();
        final ResourceGroupService rgs = newServiceWithMockedPulsar();
        try {
            rgs.resourceGroupCreate(rgName, newRGConfig());
            simulateDeleteWindow(rgs, rgName);
            assertThatThrownBy(() -> rgs.getPublishRateLimiters(rgName))
                    .as("publish rate read of a resource group that is being deleted")
                    .isInstanceOf(PulsarAdminException.class)
                    .hasMessageContaining("does not exist");
        } finally {
            rgs.close();
        }
    }

    @DataProvider
    public ResourceGroupRefTypes[] tenantAndNamespaceReferenceTypes() {
        return new ResourceGroupRefTypes[] {ResourceGroupRefTypes.Namespaces, ResourceGroupRefTypes.Tenants};
    }

    @Test(dataProvider = "tenantAndNamespaceReferenceTypes")
    public void testRegistrationRejectedAfterDeleteChecksReferences(ResourceGroupRefTypes resourceGroupReferenceType)
            throws Exception {
        String resourceGroupName = "registration-delete-" + UUID.randomUUID();
        long previousReportSuppressionIntervalMillis = ResourceGroupService.maxIntervalForSuppressingReportsMSecs;
        try (ResourceGroupService resourceGroupService = newServiceWithMockedPulsar()) {
            ResourceGroup originalResourceGroup = spyWithClassAndConstructorArgs(
                    ResourceGroup.class, resourceGroupService, resourceGroupName, newRGConfig());
            resourceGroupService.addResourceGroup(originalResourceGroup);
            FutureTask<PulsarAdminException> registrationTask = new FutureTask<>(() -> catchThrowableOfType(
                    PulsarAdminException.class,
                    () -> registerReference(resourceGroupService, resourceGroupName, resourceGroupReferenceType)));
            Thread registrationThread = new Thread(registrationTask, "group-register");

            // Deletion has verified that the group has no references.
            // Attempt registration before the group is marked as deleted.
            doAnswer(invocation -> {
                registrationThread.start();
                awaitFinishedOrBlockedBy(registrationThread, Thread.currentThread());
                return invocation.callRealMethod();
            }).when(originalResourceGroup).markDeleted();

            try {
                resourceGroupService.resourceGroupDelete(resourceGroupName);
            } finally {
                awaitThreadTermination(registrationThread);
            }
            PulsarAdminException registrationFailure = registrationTask.get(10, SECONDS);
            assertThat(resourceGroupService.getResourceGroupInternal(resourceGroupName)).isNull();

            // A stale tenant or namespace mapping would still allow usage updates
            // against the deleted resource group.
            assertThat(resourceGroupService.incrementUsage(
                    ORIGINAL_NAMESPACE.getTenant(), ORIGINAL_NAMESPACE.getLocalName(),
                    ResourceGroupMonitoringClass.Publish, new BytesAndMessagesCount())).isFalse();
            assertThat(originalResourceGroup.getResourceGroupNumOfNSRefs()).isZero();
            assertThat(originalResourceGroup.getResourceGroupNumOfTenantRefs()).isZero();
            assertThat(resourceGroupService.isSchedulersRunning()).isFalse();
            assertThat(registrationFailure).hasMessage("Resource group does not exist: " + resourceGroupName);
        } finally {
            ResourceGroupService.maxIntervalForSuppressingReportsMSecs = previousReportSuppressionIntervalMillis;
        }
    }

    @Test(dataProvider = "tenantAndNamespaceReferenceTypes")
    public void testDeleteRejectedAfterRegistrationLooksUpGroup(ResourceGroupRefTypes resourceGroupReferenceType)
            throws Exception {
        String resourceGroupName = "registration-first-" + UUID.randomUUID();
        long previousReportSuppressionIntervalMillis = ResourceGroupService.maxIntervalForSuppressingReportsMSecs;
        try (ResourceGroupService resourceGroupService = newServiceWithMockedPulsar()) {
            ResourceGroup resourceGroup = spyWithClassAndConstructorArgs(
                    ResourceGroup.class, resourceGroupService, resourceGroupName, newRGConfig());
            resourceGroupService.addResourceGroup(resourceGroup);
            FutureTask<PulsarAdminException> deletionTask = new FutureTask<>(() -> catchThrowableOfType(
                    PulsarAdminException.class, () -> resourceGroupService.resourceGroupDelete(resourceGroupName)));
            Thread deletionThread = new Thread(deletionTask, "group-delete");

            // Registration has found the group but has not added its first reference yet.
            // Deletion must wait until that reference is visible.
            doAnswer(invocation -> {
                deletionThread.start();
                awaitFinishedOrBlockedBy(deletionThread, Thread.currentThread());
                return invocation.callRealMethod();
            }).when(resourceGroup).registerUsage(any(), eq(resourceGroupReferenceType), eq(true), any());

            try {
                registerReference(resourceGroupService, resourceGroupName, resourceGroupReferenceType);
            } finally {
                awaitThreadTermination(deletionThread);
            }
            PulsarAdminException deletionFailure = deletionTask.get(10, SECONDS);
            ResourceGroup remainingResourceGroup = resourceGroupService.getResourceGroupInternal(resourceGroupName);
            try {
                assertThat(remainingResourceGroup).isSameAs(resourceGroup);
                assertThat(deletionFailure).hasMessageContaining("still has");
                assertThat(resourceGroupService.incrementUsage(
                        ORIGINAL_NAMESPACE.getTenant(), ORIGINAL_NAMESPACE.getLocalName(),
                        ResourceGroupMonitoringClass.Publish, new BytesAndMessagesCount())).isTrue();
            } finally {
                if (remainingResourceGroup != null) {
                    unregisterReference(resourceGroupService, resourceGroupName, resourceGroupReferenceType);
                    resourceGroupService.resourceGroupDelete(resourceGroupName);
                }
            }
        } finally {
            ResourceGroupService.maxIntervalForSuppressingReportsMSecs = previousReportSuppressionIntervalMillis;
        }
    }

    @Test(dataProvider = "tenantAndNamespaceReferenceTypes")
    public void testLastUnregisterCannotRemoveNewConsumer(ResourceGroupRefTypes resourceGroupReferenceType)
            throws Exception {
        String resourceGroupName = "unregister-recreate-" + UUID.randomUUID();
        ResourceUsageTopicTransportManager transportManager = mock(ResourceUsageTopicTransportManager.class);
        // The transport registers and removes consumers by group name, even after a same-name recreation.
        Map<String, ResourceUsageConsumer> consumersByGroupName = new ConcurrentHashMap<>();
        doAnswer(invocation -> {
            ResourceUsageConsumer registeredConsumer = invocation.getArgument(0);
            return consumersByGroupName.put(registeredConsumer.getID(), registeredConsumer);
        }).when(transportManager).registerResourceUsageConsumer(any());

        long previousReportSuppressionIntervalMillis = ResourceGroupService.maxIntervalForSuppressingReportsMSecs;
        try (ResourceGroupService resourceGroupService = newServiceWithMockedPulsar(transportManager)) {
            resourceGroupService.resourceGroupCreate(resourceGroupName, newRGConfig());
            registerReference(resourceGroupService, resourceGroupName, resourceGroupReferenceType);
            ResourceGroup originalResourceGroup = resourceGroupService.getResourceGroupInternal(resourceGroupName);
            ResourceUsageConsumer registeredConsumerBeforeRecreation = consumersByGroupName.get(resourceGroupName);

            NamespaceName newGroupNamespace = NamespaceName.get("other-tenant/other");
            FutureTask<ResourceGroup> recreationTask = new FutureTask<>(() -> {
                resourceGroupService.resourceGroupDelete(resourceGroupName);
                resourceGroupService.resourceGroupCreate(resourceGroupName, newRGConfig());
                resourceGroupService.registerNameSpace(resourceGroupName, newGroupNamespace);
                return resourceGroupService.getNamespaceResourceGroup(newGroupNamespace);
            });
            Thread recreationThread = new Thread(recreationTask, "group-recreate");

            // Pause unregistration after the last reference is removed, but before
            // the transport removes the old consumer. If recreation completes here,
            // removal by group name would discard the new consumer.
            doAnswer(invocation -> {
                recreationThread.start();
                awaitFinishedOrBlockedBy(recreationThread, Thread.currentThread());
                return consumersByGroupName.remove(resourceGroupName);
            }).when(transportManager).unregisterResourceUsageConsumer(originalResourceGroup.ruConsumer);

            try {
                unregisterReference(resourceGroupService, resourceGroupName, resourceGroupReferenceType);
            } finally {
                awaitThreadTermination(recreationThread);
            }
            ResourceGroup recreatedResourceGroup = recreationTask.get(10, SECONDS);
            try {
                assertThat(registeredConsumerBeforeRecreation).isSameAs(originalResourceGroup.ruConsumer);
                assertThat(recreatedResourceGroup).isNotNull().isNotSameAs(originalResourceGroup);
                assertThat(consumersByGroupName.get(resourceGroupName)).isSameAs(recreatedResourceGroup.ruConsumer);
            } finally {
                resourceGroupService.unRegisterNameSpace(resourceGroupName, newGroupNamespace);
                resourceGroupService.resourceGroupDelete(resourceGroupName);
            }
        } finally {
            ResourceGroupService.maxIntervalForSuppressingReportsMSecs = previousReportSuppressionIntervalMillis;
        }
    }

    /** Puts the group in the state resourceGroupDelete leaves it in before removing it from the map. */
    private static void simulateDeleteWindow(ResourceGroupService rgs, String rgName) {
        final ResourceGroup rg = rgs.getResourceGroupInternal(rgName);
        assertThat(rg).as("resource group " + rgName).isNotNull();
        rg.resourceGroupPublishLimiter = null;
    }

    /**
     * Builds a {@link ResourceGroupService} on a mocked {@link PulsarService}: enough of the metadata-store
     * wiring for the config listeners to initialize against empty lists, and an executor that runs tasks
     * inline, so no broker or metadata store is needed for this test.
     */
    private static ResourceGroupService newServiceWithMockedPulsar() {
        return newServiceWithMockedPulsar(mock(ResourceUsageTopicTransportManager.class));
    }

    private static ResourceGroupService newServiceWithMockedPulsar(
            ResourceUsageTopicTransportManager transportManager) {
        final PulsarService pulsar = mock(PulsarService.class);
        when(pulsar.getConfiguration()).thenReturn(new ServiceConfiguration());
        when(pulsar.getMonotonicClock()).thenReturn(mock(MonotonicClock.class));

        final ScheduledExecutorService executor = mock(ScheduledExecutorService.class);
        doAnswer(invocation -> {
            invocation.getArgument(0, Runnable.class).run();
            return null;
        }).when(executor).execute(any(Runnable.class));
        when(pulsar.getExecutor()).thenReturn(executor);

        final PulsarResources resources = mock(PulsarResources.class);
        when(pulsar.getPulsarResources()).thenReturn(resources);

        final MetadataStore rgStore = mock(MetadataStore.class);
        when(rgStore.registerCancellableListener(any())).thenReturn(() -> {
        });
        final ResourceGroupResources rgResources = mock(ResourceGroupResources.class);
        when(rgResources.getStore()).thenReturn(rgStore);
        when(rgResources.listResourceGroupsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resources.getResourcegroupResources()).thenReturn(rgResources);

        final MetadataStore nsStore = mock(MetadataStore.class);
        when(nsStore.registerCancellableListener(any())).thenReturn(() -> {
        });
        final NamespaceResources nsResources = mock(NamespaceResources.class);
        when(nsResources.getStore()).thenReturn(nsStore);
        when(resources.getNamespaceResources()).thenReturn(nsResources);

        final TenantResources tenantResources = mock(TenantResources.class);
        when(tenantResources.listTenantsAsync())
                .thenReturn(CompletableFuture.completedFuture(Collections.emptyList()));
        when(resources.getTenantResources()).thenReturn(tenantResources);

        final ResourceQuotaCalculator unusedQuotaCalculator = new ResourceQuotaCalculator() {
            @Override
            public boolean needToReportLocalUsage(long currentBytesUsed, long lastReportedBytes,
                                                  long currentMessagesUsed, long lastReportedMessages,
                                                  long lastReportTimeMSecsSinceEpoch) {
                return false;
            }

            @Override
            public long computeLocalQuota(long confUsage, long myUsage, long[] allUsages) {
                return 0;
            }
        };
        return new ResourceGroupService(pulsar, TimeUnit.MILLISECONDS, transportManager, unusedQuotaCalculator);
    }

    private static org.apache.pulsar.common.policies.data.ResourceGroup newRGConfig() {
        final org.apache.pulsar.common.policies.data.ResourceGroup config =
                new org.apache.pulsar.common.policies.data.ResourceGroup();
        config.setPublishRateInMsgs(0);
        config.setPublishRateInBytes(0L);
        config.setDispatchRateInMsgs(0);
        config.setDispatchRateInBytes(0L);
        return config;
    }

    private static void registerReference(ResourceGroupService resourceGroupService, String resourceGroupName,
            ResourceGroupRefTypes resourceGroupReferenceType) throws PulsarAdminException {
        if (resourceGroupReferenceType == ResourceGroupRefTypes.Tenants) {
            resourceGroupService.registerTenant(resourceGroupName, ORIGINAL_NAMESPACE.getTenant());
        } else {
            resourceGroupService.registerNameSpace(resourceGroupName, ORIGINAL_NAMESPACE);
        }
    }

    private static void unregisterReference(ResourceGroupService resourceGroupService, String resourceGroupName,
            ResourceGroupRefTypes resourceGroupReferenceType) throws PulsarAdminException {
        if (resourceGroupReferenceType == ResourceGroupRefTypes.Tenants) {
            resourceGroupService.unRegisterTenant(resourceGroupName, ORIGINAL_NAMESPACE.getTenant());
        } else {
            resourceGroupService.unRegisterNameSpace(resourceGroupName, ORIGINAL_NAMESPACE);
        }
    }

    // Without synchronization the competing operation can finish. With it, the owner must resume first.
    private static void awaitFinishedOrBlockedBy(Thread competingThread, Thread lockOwner) {
        Awaitility.await().atMost(10, SECONDS).until(() ->
                !competingThread.isAlive() || isBlockedBy(competingThread, lockOwner));
    }

    private static boolean isBlockedBy(Thread competingThread, Thread lockOwner) {
        ThreadInfo threadInfo = ManagementFactory.getThreadMXBean()
                .getThreadInfo(competingThread.threadId());
        return threadInfo != null
                && threadInfo.getThreadState() == Thread.State.BLOCKED
                && threadInfo.getLockOwnerId() == lockOwner.threadId();
    }

    private static void awaitThreadTermination(Thread thread) throws InterruptedException {
        thread.join(SECONDS.toMillis(10));
        assertThat(thread.isAlive()).as("%s still running", thread.getName()).isFalse();
    }
}