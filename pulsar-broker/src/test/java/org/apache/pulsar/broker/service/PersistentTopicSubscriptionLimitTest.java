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
package org.apache.pulsar.broker.service;

import static org.apache.pulsar.broker.BrokerTestUtil.spyWithClassAndConstructorArgsRecordingInvocations;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import com.google.common.util.concurrent.Uninterruptibles;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;
import org.apache.bookkeeper.mledger.AsyncCallbacks.CloseCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteCursorCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.DeleteLedgerCallback;
import org.apache.bookkeeper.mledger.AsyncCallbacks.OpenCursorCallback;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.pulsar.broker.service.persistent.PersistentSubscription;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.broker.testcontext.SpyConfig.SpyType;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.common.api.proto.CommandSubscribe.InitialPosition;
import org.apache.pulsar.common.api.proto.CommandSubscribe.SubType;
import org.apache.pulsar.common.util.Codec;
import org.apache.pulsar.common.util.FutureUtil;
import org.apache.pulsar.compaction.Compactor;
import org.awaitility.Awaitility;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

@Test(groups = "broker")
public class PersistentTopicSubscriptionLimitTest {
    private static final String TOPIC_NAME = "persistent://tenant/ns/subscription-limit";

    private final List<Object> ownedMocks = new CopyOnWriteArrayList<>();
    private PulsarTestContext pulsarTestContext;
    private ManagedLedger ledgerMock;
    private TransportCnx connection;
    private PersistentTopic topic;

    @BeforeMethod(alwaysRun = true)
    public void setup() throws Exception {
        pulsarTestContext = PulsarTestContext.builderForNonStartableContext()
                .configCustomizer(config -> {
                    config.setTopicLevelPoliciesEnabled(false);
                    config.setBrokerShutdownTimeoutMs(5000L);
                })
                .spyConfigCustomizer(spies -> spies.brokerService(SpyType.SPY))
                .build();
        doReturn(CompletableFuture.completedFuture(null)).when(pulsarTestContext.getBrokerService())
                .checkTopicNsOwnership(TOPIC_NAME);
        connection = trackMockForCleanup(mock(TransportCnx.class));
        doReturn(true).when(connection).isActive();
        doReturn(trackMockForCleanup(mock(PulsarCommandSender.class))).when(connection).getCommandSender();

        ledgerMock = trackMockForCleanup(mock(ManagedLedger.class));
        doReturn(new ManagedLedgerConfig()).when(ledgerMock).getConfig();
        doReturn(List.of()).when(ledgerMock).getCursors();
        doAnswer(invocation -> {
            OpenCursorCallback openCursorCallback = invocation.getArgument(4);
            openCursorCallback.openCursorComplete(mockCursor(invocation.getArgument(0), true), null);
            return null;
        }).when(ledgerMock).asyncOpenCursor(anyString(), any(), any(), any(), any(), any());
        doAnswer(invocation -> mockCursor(invocation.getArgument(1), false))
                .when(ledgerMock).newNonDurableCursor(any(Position.class), anyString(), any(), anyBoolean());
        doAnswer(invocation -> {
            DeleteCursorCallback deleteCursorCallback = invocation.getArgument(1);
            deleteCursorCallback.deleteCursorComplete(null);
            return null;
        }).when(ledgerMock).asyncDeleteCursor(anyString(), any(), any());
        doAnswer(invocation -> {
            CloseCallback closeLedgerCallback = invocation.getArgument(0);
            closeLedgerCallback.closeComplete(null);
            return null;
        }).when(ledgerMock).asyncClose(any(), any());
    }

    @AfterMethod(alwaysRun = true)
    public void teardown() throws Exception {
        try (PulsarTestContext context = pulsarTestContext) {
            if (topic != null) {
                topic.close().get(30, TimeUnit.SECONDS);
            }
        } finally {
            ownedMocks.forEach(mock -> Mockito.framework().clearInlineMock(mock));
            ownedMocks.clear();
            topic = null;
            connection = null;
            ledgerMock = null;
            pulsarTestContext = null;
        }
    }

    @DataProvider
    public Object[][] pendingSubscriptionRequestCases() {
        return new Object[][] {
                {false, SubscriptionMode.Durable},
                {true, SubscriptionMode.Durable},
                {false, SubscriptionMode.NonDurable}
        };
    }

    @Test(dataProvider = "pendingSubscriptionRequestCases")
    public void testSubscriptionLimitCountsPendingRequests(
            boolean hasExistingSubscription, SubscriptionMode competingSubscriptionMode) throws Exception {
        createTopicWithSubscriptionLimit(hasExistingSubscription ? 2 : 1);
        String existingSubscriptionName = "existing";
        String pendingSubscriptionName = "pending";
        String competingSubscriptionName = "competing";

        Subscription existingSubscription = null;
        if (hasExistingSubscription) {
            existingSubscription = topic.createSubscription(
                    existingSubscriptionName, InitialPosition.Latest, false, Map.of())
                    .get(30, TimeUnit.SECONDS);
        }
        List<OpenCursorCallback> pendingCursorOpenCallbacks = delayCursorOpens(pendingSubscriptionName);
        var firstSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(firstSubscriptionFuture).isNotDone();
        assertThat(pendingCursorOpenCallbacks).hasSize(1);
        assertThat(topic.getSubscription(pendingSubscriptionName)).isNull();

        requestSubscriptionAndAssertLimitExceeded(competingSubscriptionName, competingSubscriptionMode);
        if (hasExistingSubscription) {
            assertThat(topic.createSubscription(
                    existingSubscriptionName, InitialPosition.Latest, false, Map.of())
                    .get(30, TimeUnit.SECONDS)).isSameAs(existingSubscription);
        }

        // At the limit, another request for the same subscription is still allowed.
        var duplicateSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(duplicateSubscriptionFuture).isNotDone();
        ManagedCursor pendingCursor = mockCursor(pendingSubscriptionName, true);
        // Both requests count as one subscription but have separate cursor callbacks.
        pendingCursorOpenCallbacks.forEach(
                openCursorCallback -> openCursorCallback.openCursorComplete(pendingCursor, null));
        assertThat(firstSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(topic.getSubscription(pendingSubscriptionName));
        assertThat(duplicateSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(topic.getSubscription(pendingSubscriptionName));
    }

    @Test
    public void testSubscriptionLimitRejectsSecondSubscriptionWhileRegisteringFirst() throws Exception {
        pulsarTestContext.getConfig().setMaxSubscriptionsPerTopic(1);
        String registeringSubscriptionName = "registering";
        String competingSubscriptionName = "competing";

        var subscriptionRegistrationStartedLatch = new CountDownLatch(1);
        var allowSubscriptionRegistrationLatch = new CountDownLatch(1);
        topic = new PersistentTopic(TOPIC_NAME, ledgerMock, pulsarTestContext.getBrokerService()) {
            @Override
            protected PersistentSubscription createPersistentSubscription(String subscriptionName, ManagedCursor cursor,
                    Boolean replicated, Map<String, String> subscriptionProperties) {
                // Pause after the cursor opens but before the first subscription is registered.
                if (registeringSubscriptionName.equals(subscriptionName)) {
                    subscriptionRegistrationStartedLatch.countDown();
                    assertThat(Uninterruptibles.awaitUninterruptibly(
                            allowSubscriptionRegistrationLatch, 30, TimeUnit.SECONDS)).isTrue();
                }
                return super.createPersistentSubscription(subscriptionName, cursor, replicated, subscriptionProperties);
            }
        };
        topic.initialize().get(30, TimeUnit.SECONDS);

        var pendingCursorOpenCallbacks = delayCursorOpens(registeringSubscriptionName);
        var registeringSubscriptionFuture = topic.createSubscription(
                registeringSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(pendingCursorOpenCallbacks).hasSize(1);
        ManagedCursor pendingCursor = mockCursor(registeringSubscriptionName, true);
        var cursorOpenCallbackFuture = new FutureTask<>(
                () -> pendingCursorOpenCallbacks.getFirst().openCursorComplete(pendingCursor, null), null);
        new Thread(cursorOpenCallbackFuture, "subscription-limit-callback").start();
        try {
            assertThat(subscriptionRegistrationStartedLatch.await(30, TimeUnit.SECONDS)).isTrue();
            assertThat(topic.getSubscription(registeringSubscriptionName)).isNull();
            requestSubscriptionAndAssertLimitExceeded(competingSubscriptionName, SubscriptionMode.Durable);
        } finally {
            allowSubscriptionRegistrationLatch.countDown();
            cursorOpenCallbackFuture.get(30, TimeUnit.SECONDS);
        }
        assertThat(registeringSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(topic.getSubscription(registeringSubscriptionName));
        assertThat(topic.getSubscriptions()).containsOnlyKeys(registeringSubscriptionName);
    }

    @DataProvider
    public Object[][] firstCursorOpenStates() {
        return new Object[][] {{false}, {true}};
    }

    @Test(dataProvider = "firstCursorOpenStates")
    public void testSubscriptionLimitCountsSameNameRequestsOnce(boolean completeFirstCursorOpen) throws Exception {
        createTopicWithSubscriptionLimit(2);
        String pendingSubscriptionName = "pending";
        String secondSubscriptionName = "second";
        String thirdSubscriptionName = "third";

        List<OpenCursorCallback> pendingCursorOpenCallbacks = delayCursorOpens(pendingSubscriptionName);
        var firstSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        var duplicateSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(pendingCursorOpenCallbacks).hasSize(2);
        var firstCursorOpenCallback = pendingCursorOpenCallbacks.getFirst();
        var duplicateCursorOpenCallback = pendingCursorOpenCallbacks.getLast();
        ManagedCursor pendingCursor = mockCursor(pendingSubscriptionName, true);
        if (completeFirstCursorOpen) {
            // Complete only the first open so the same name is both registered and pending.
            firstCursorOpenCallback.openCursorComplete(pendingCursor, null);
            assertThat(topic.getSubscription(pendingSubscriptionName)).isNotNull();
        } else {
            assertThat(topic.getSubscription(pendingSubscriptionName)).isNull();
        }
        assertThat(duplicateSubscriptionFuture).isNotDone();

        // The two requests count as one subscription, so only one more name is allowed.
        List<OpenCursorCallback> secondSubscriptionCursorOpenCallbacks = delayCursorOpens(secondSubscriptionName);
        var secondSubscriptionFuture = topic.createSubscription(
                secondSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(secondSubscriptionFuture).isNotDone();
        assertThat(secondSubscriptionCursorOpenCallbacks).hasSize(1);
        requestSubscriptionAndAssertLimitExceeded(thirdSubscriptionName, SubscriptionMode.Durable);

        // Complete the accepted requests and verify that only two subscriptions are registered.
        secondSubscriptionCursorOpenCallbacks.getFirst()
                .openCursorComplete(mockCursor(secondSubscriptionName, true), null);
        if (!completeFirstCursorOpen) {
            firstCursorOpenCallback.openCursorComplete(pendingCursor, null);
        }
        duplicateCursorOpenCallback.openCursorComplete(pendingCursor, null);
        assertThat(secondSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(topic.getSubscription(secondSubscriptionName));
        assertThat(firstSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(duplicateSubscriptionFuture.get(30, TimeUnit.SECONDS));
        assertThat(topic.getSubscriptions()).containsOnlyKeys(pendingSubscriptionName, secondSubscriptionName);
    }

    @Test(dataProvider = "firstCursorOpenStates")
    public void testSubscriptionLimitExcludesPendingCompaction(boolean completeFirstCursorOpen) throws Exception {
        createTopicWithSubscriptionLimit(1);
        String compactionSubscriptionName = Compactor.COMPACTION_SUBSCRIPTION;
        String allowedSubscriptionName = "allowed";
        String rejectedSubscriptionName = "rejected";

        var compactionCursorOpenCallbacks = delayCursorOpens(compactionSubscriptionName);
        var firstCompactionFuture = topic.createSubscription(
                compactionSubscriptionName, InitialPosition.Latest, false, Map.of());
        ManagedCursor compactionCursor = mockCursor(compactionSubscriptionName, true);
        CompletableFuture<Subscription> pendingCompactionFuture;
        if (completeFirstCursorOpen) {
            // Register the compaction subscription while another open for it is still pending.
            pendingCompactionFuture = topic.createSubscription(
                    compactionSubscriptionName, InitialPosition.Latest, false, Map.of());
            assertThat(compactionCursorOpenCallbacks).hasSize(2);
            var firstCursorOpenCallback = compactionCursorOpenCallbacks.getFirst();
            firstCursorOpenCallback.openCursorComplete(compactionCursor, null);
            assertThat(topic.getSubscription(compactionSubscriptionName)).isNotNull();
        } else {
            pendingCompactionFuture = firstCompactionFuture;
            assertThat(compactionCursorOpenCallbacks).hasSize(1);
            assertThat(topic.getSubscription(compactionSubscriptionName)).isNull();
        }
        var pendingCompactionCallback = compactionCursorOpenCallbacks.getLast();
        assertThat(pendingCompactionFuture).isNotDone();

        // Only the ordinary subscription counts, even if compaction is both registered and pending.
        var allowedSubscriptionCursorOpenCallbacks = delayCursorOpens(allowedSubscriptionName);
        var allowedSubscriptionFuture = topic.createSubscription(
                allowedSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(allowedSubscriptionFuture).isNotDone();
        assertThat(allowedSubscriptionCursorOpenCallbacks).hasSize(1);
        requestSubscriptionAndAssertLimitExceeded(rejectedSubscriptionName, SubscriptionMode.Durable);

        // Complete both requests and verify that compaction and the ordinary subscription coexist.
        allowedSubscriptionCursorOpenCallbacks.getFirst()
                .openCursorComplete(mockCursor(allowedSubscriptionName, true), null);
        pendingCompactionCallback.openCursorComplete(compactionCursor, null);
        assertThat(allowedSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(topic.getSubscription(allowedSubscriptionName));
        var compactionSubscription = pendingCompactionFuture.get(30, TimeUnit.SECONDS);
        assertThat(compactionSubscription).isSameAs(topic.getSubscription(compactionSubscriptionName));
        if (completeFirstCursorOpen) {
            assertThat(firstCompactionFuture.get(30, TimeUnit.SECONDS)).isSameAs(compactionSubscription);
        }
        assertThat(topic.getSubscriptions()).containsOnlyKeys(compactionSubscriptionName, allowedSubscriptionName);
    }

    @Test
    public void testSubscriptionLimitExcludesRegisteredCompactionWhileAnotherRequestIsPending() throws Exception {
        createTopicWithSubscriptionLimit(2);
        String compactionSubscriptionName = Compactor.COMPACTION_SUBSCRIPTION;
        String pendingSubscriptionName = "pending";
        String allowedSubscriptionName = "allowed";
        String rejectedSubscriptionName = "rejected";

        var compactionSubscription = topic.createSubscription(
                compactionSubscriptionName, InitialPosition.Earliest, false, Map.of())
                .get(30, TimeUnit.SECONDS);
        assertThat(compactionSubscription).isSameAs(topic.getSubscription(compactionSubscriptionName));

        var pendingCursorOpenCallbacks = delayCursorOpens(pendingSubscriptionName);
        var pendingSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(pendingSubscriptionFuture).isNotDone();
        assertThat(pendingCursorOpenCallbacks).hasSize(1);
        // Compaction does not count, so the pending request leaves room for one more subscription.
        topic.createSubscription(allowedSubscriptionName, InitialPosition.Latest, false, Map.of())
                .get(30, TimeUnit.SECONDS);
        requestSubscriptionAndAssertLimitExceeded(rejectedSubscriptionName, SubscriptionMode.Durable);

        pendingCursorOpenCallbacks.getFirst().openCursorComplete(mockCursor(pendingSubscriptionName, true), null);
        assertThat(pendingSubscriptionFuture.get(30, TimeUnit.SECONDS))
                .isSameAs(topic.getSubscription(pendingSubscriptionName));
        assertThat(topic.getSubscriptions())
                .containsOnlyKeys(compactionSubscriptionName, pendingSubscriptionName, allowedSubscriptionName);
    }

    @DataProvider
    public Object[][] subscriptionLimitsDuringCompactionRemoval() {
        return new Object[][] {{1}, {2}};
    }

    @Test(dataProvider = "subscriptionLimitsDuringCompactionRemoval")
    public void testSubscriptionLimitIsEnforcedDuringCompactionRemoval(int maxSubscriptionsPerTopic) throws Exception {
        pulsarTestContext.getConfig().setMaxSubscriptionsPerTopic(maxSubscriptionsPerTopic);
        String compactionSubscriptionName = Compactor.COMPACTION_SUBSCRIPTION;
        String existingSubscriptionName = "existing";
        String newSubscriptionName = "new";

        doReturn(List.of(mockCursor(compactionSubscriptionName, true))).when(ledgerMock).getCursors();
        doAnswer(invocation -> {
            DeleteLedgerCallback deleteLedgerCallback = invocation.getArgument(2);
            deleteLedgerCallback.deleteLedgerComplete(null);
            return null;
        }).when(pulsarTestContext.getDefaultManagedLedgerFactory()).asyncDelete(any(), any(), any(), any());
        topic = trackMockForCleanup(spyWithClassAndConstructorArgsRecordingInvocations(
                PersistentTopic.class, TOPIC_NAME, ledgerMock, pulsarTestContext.getBrokerService()));
        topic.initialize().get(30, TimeUnit.SECONDS);
        topic.createSubscription(existingSubscriptionName, InitialPosition.Latest, false, Map.of())
                .get(30, TimeUnit.SECONDS);

        // Hold the deletion until the subscription limit check reads the registered count.
        doNothing().when(ledgerMock).asyncDeleteCursor(eq(Codec.encode(compactionSubscriptionName)), any(), any());
        var compactionUnsubscribeFuture = topic.unsubscribe(compactionSubscriptionName);
        var deleteCursorCallbackCaptor = ArgumentCaptor.forClass(DeleteCursorCallback.class);
        verify(ledgerMock).asyncDeleteCursor(eq(Codec.encode(compactionSubscriptionName)),
                deleteCursorCallbackCaptor.capture(), any());
        assertThat(compactionUnsubscribeFuture).isNotDone();

        var liveSubscriptions = topic.getSubscriptions();
        assertThat(liveSubscriptions).containsOnlyKeys(existingSubscriptionName, compactionSubscriptionName);
        var subscriptionsForLimitCheck = trackMockForCleanup(mock(Map.class, delegatesTo(liveSubscriptions)));
        doAnswer(ignored -> {
            int sizeBeforeRemoval = liveSubscriptions.size();
            deleteCursorCallbackCaptor.getValue().deleteCursorComplete(null);
            // At limit 1, the existing subscription alone must block the new one.
            // At limit 2, the count before removal includes compaction and must still allow the new one.
            return maxSubscriptionsPerTopic == 1 ? liveSubscriptions.size() : sizeBeforeRemoval;
        }).doAnswer(delegatesTo(liveSubscriptions)).when(subscriptionsForLimitCheck).size();
        doReturn(subscriptionsForLimitCheck).when(topic).getSubscriptions();

        if (maxSubscriptionsPerTopic == 1) {
            requestSubscriptionAndAssertLimitExceeded(newSubscriptionName, SubscriptionMode.Durable);
            assertThat(liveSubscriptions).containsOnlyKeys(existingSubscriptionName);
        } else {
            topic.createNewSubscription(newSubscriptionName, InitialPosition.Latest, false, Map.of())
                    .get(30, TimeUnit.SECONDS);
            assertThat(liveSubscriptions).containsOnlyKeys(existingSubscriptionName, newSubscriptionName);
        }
        assertThat(compactionUnsubscribeFuture).isCompleted();
    }

    @Test
    public void testSubscriptionLimitAllowsNewSubscriptionOnlyAfterBothCursorOpensFail() throws Exception {
        createTopicWithSubscriptionLimit(1);
        String pendingSubscriptionName = "pending";
        String retrySubscriptionName = "retry";

        List<OpenCursorCallback> pendingCursorOpenCallbacks = delayCursorOpens(pendingSubscriptionName);
        var firstSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        var duplicateSubscriptionFuture = topic.createSubscription(
                pendingSubscriptionName, InitialPosition.Latest, false, Map.of());
        assertThat(pendingCursorOpenCallbacks).hasSize(2);
        var firstCursorOpenCallback = pendingCursorOpenCallbacks.getFirst();
        var duplicateCursorOpenCallback = pendingCursorOpenCallbacks.getLast();

        ManagedLedgerException cursorOpenFailure = new ManagedLedgerException("cursor open failed");
        // The duplicate request still counts toward the limit after the first open fails.
        firstCursorOpenCallback.openCursorFailed(cursorOpenFailure, null);
        assertThatThrownBy(() -> firstSubscriptionFuture.get(30, TimeUnit.SECONDS)).hasRootCause(cursorOpenFailure);

        assertThat(duplicateSubscriptionFuture).isNotDone();
        assertThatThrownBy(() -> topic.createNewSubscription(
                retrySubscriptionName, InitialPosition.Latest, false, Map.of())
                .get(30, TimeUnit.SECONDS)).hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
        verifyNoCursorOpenAttempted(retrySubscriptionName);

        // Once both opens fail, retrying the rejected subscription must succeed immediately.
        var immediateRetryFuture = duplicateSubscriptionFuture.exceptionallyCompose(error ->
                topic.createNewSubscription(retrySubscriptionName, InitialPosition.Latest, false, Map.of()));
        duplicateCursorOpenCallback.openCursorFailed(cursorOpenFailure, null);
        assertThatThrownBy(() -> duplicateSubscriptionFuture.get(30, TimeUnit.SECONDS)).hasRootCause(cursorOpenFailure);
        immediateRetryFuture.get(30, TimeUnit.SECONDS);
        assertThat(topic.getSubscriptions()).containsOnlyKeys(retrySubscriptionName);
    }

    @DataProvider
    public Object[][] subscriptionModeCombinations() {
        return new Object[][] {
                {SubscriptionMode.Durable, SubscriptionMode.Durable},
                {SubscriptionMode.NonDurable, SubscriptionMode.NonDurable},
                {SubscriptionMode.Durable, SubscriptionMode.NonDurable},
                {SubscriptionMode.NonDurable, SubscriptionMode.Durable}
        };
    }

    @Test(dataProvider = "subscriptionModeCombinations")
    public void testSubscriptionLimitOfOneAllowsOnlyOneConcurrentSubscription(
            SubscriptionMode waitingSubscriptionMode, SubscriptionMode winningSubscriptionMode) throws Exception {
        createTopicWithSubscriptionLimit(1);
        String waitingSubscriptionName = "waiting";
        String winningSubscriptionName = "winning";

        FutureTask<Consumer> waitingConsumerFuture = new FutureTask<>(
                () -> subscribe(waitingSubscriptionName, 1, waitingSubscriptionMode).get(30, TimeUnit.SECONDS));
        Thread waitingSubscriptionThread = new Thread(waitingConsumerFuture, "subscription-limit-waiter");
        CompletableFuture<Consumer> winningConsumerFuture = new CompletableFuture<>();
        try (AutoCloseable closeWinningConsumer = () -> closeConsumerIfCreated(winningConsumerFuture);
             AutoCloseable closeWaitingConsumer = () -> closeConsumerIfCreated(waitingConsumerFuture);
             AutoCloseable joinWaitingThread = () -> assertThat(waitingSubscriptionThread.join(Duration.ofSeconds(30)))
                     .as("waiting request finished").isTrue()) {
            synchronized (ledgerMock) {
                // The first request blocks on the ledger lock. Any check outside the lock would have passed.
                waitingSubscriptionThread.start();
                Awaitility.await().until(() -> isBlockedOnLedgerLock(waitingSubscriptionThread));

                // This thread can reenter the lock, so the winning request reaches the limit while the other waits.
                FutureUtil.completeAfter(winningConsumerFuture,
                        subscribe(winningSubscriptionName, 2, winningSubscriptionMode));
                assertThat(topic.getSubscription(winningSubscriptionName)).isNotNull();
            }

            Consumer winningConsumer = winningConsumerFuture.get(30, TimeUnit.SECONDS);
            assertThatThrownBy(() -> waitingConsumerFuture.get(30, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            verifyNoCursorOpenAttempted(waitingSubscriptionName);
            assertThat(topic.getSubscriptions()).containsOnlyKeys(winningSubscriptionName);
            assertThat(topic.getSubscription(winningSubscriptionName).getConsumers()).containsExactly(winningConsumer);
            assertThat(topic.currentUsageCount()).isOne();
        }
    }

    private <T> T trackMockForCleanup(T mock) {
        ownedMocks.add(mock);
        return mock;
    }

    private ManagedCursor mockCursor(String cursorName, boolean isDurable) {
        ManagedCursor cursor = trackMockForCleanup(mock(ManagedCursor.class));
        doReturn(cursorName).when(cursor).getName();
        doReturn(isDurable).when(cursor).isDurable();
        doReturn(ledgerMock).when(cursor).getManagedLedger();
        return cursor;
    }

    private void createTopicWithSubscriptionLimit(int maxSubscriptionsPerTopic) throws Exception {
        pulsarTestContext.getConfig().setMaxSubscriptionsPerTopic(maxSubscriptionsPerTopic);
        topic = new PersistentTopic(TOPIC_NAME, ledgerMock, pulsarTestContext.getBrokerService());
        topic.initialize().get(30, TimeUnit.SECONDS);
    }

    private List<OpenCursorCallback> delayCursorOpens(String subscriptionName) {
        // Keep callbacks in order so tests can complete requests for the same subscription separately.
        List<OpenCursorCallback> cursorOpenCallbacks = new ArrayList<>();
        doAnswer(invocation -> {
            cursorOpenCallbacks.add(invocation.getArgument(4));
            return null;
        }).when(ledgerMock).asyncOpenCursor(eq(Codec.encode(subscriptionName)), any(), any(), any(), any(), any());
        return cursorOpenCallbacks;
    }

    private CompletableFuture<Consumer> subscribe(String subscriptionName, long consumerId,
                                                   SubscriptionMode subscriptionMode) {
        return topic.subscribe(SubscriptionOption.builder().cnx(connection)
                .subscriptionName(subscriptionName).consumerId(consumerId).consumerName("consumer-" + consumerId)
                .subType(SubType.Exclusive).isDurable(subscriptionMode == SubscriptionMode.Durable)
                .initialPosition(InitialPosition.Latest).subscriptionProperties(Optional.empty())
                .metadata(Map.of()).replicatedSubscriptionStateArg(false).build());
    }

    private void requestSubscriptionAndAssertLimitExceeded(
            String subscriptionName, SubscriptionMode subscriptionMode) throws Exception {
        CompletableFuture<Consumer> consumerFuture = subscribe(subscriptionName, 1, subscriptionMode);
        try (AutoCloseable closeUnexpectedConsumer = () -> closeConsumerIfCreated(consumerFuture)) {
            assertThatThrownBy(() -> consumerFuture.get(30, TimeUnit.SECONDS))
                    .hasRootCauseInstanceOf(BrokerServiceException.NotAllowedException.class);
            verifyNoCursorOpenAttempted(subscriptionName);
            assertThat(topic.getSubscription(subscriptionName)).isNull();
        }
    }

    private static void closeConsumerIfCreated(Future<Consumer> consumerFuture) throws BrokerServiceException {
        if (consumerFuture.state() != Future.State.SUCCESS) {
            return;
        }
        Consumer consumer = consumerFuture.resultNow();
        consumer.close();
        if (consumer.getSubscription() instanceof PersistentSubscription subscription
                && !subscription.getCursor().isDurable()) {
            Awaitility.await().untilAsserted(() ->
                    assertThat(subscription.getTopic().getSubscription(subscription.getName())).isNull());
        }
    }

    private void verifyNoCursorOpenAttempted(String subscriptionName) throws ManagedLedgerException {
        verify(ledgerMock, never()).asyncOpenCursor(eq(Codec.encode(subscriptionName)),
                any(), any(), any(), any(), any());
        verify(ledgerMock, never()).newNonDurableCursor(any(Position.class), eq(subscriptionName),
                any(), anyBoolean());
    }

    private boolean isBlockedOnLedgerLock(Thread waitingSubscriptionThread) {
        ThreadInfo threadInfo = ManagementFactory.getThreadMXBean().getThreadInfo(waitingSubscriptionThread.threadId());
        return threadInfo != null && threadInfo.getThreadState() == Thread.State.BLOCKED
                && threadInfo.getLockInfo() != null
                && threadInfo.getLockInfo().getIdentityHashCode() == System.identityHashCode(ledgerMock);
    }
}
