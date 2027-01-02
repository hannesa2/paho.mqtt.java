/*******************************************************************************
 * Copyright (c) 2026 Richard Maxwell
 *
 * All rights reserved. This program and the accompanying materials
 * are made available under the terms of the Eclipse Public License v2.0
 * and Eclipse Distribution License v1.0 which accompany this distribution.
 *
 * The Eclipse Public License is available at
 *    https://www.eclipse.org/legal/epl-2.0
 * and the Eclipse Distribution License is available at
 *   https://www.eclipse.org/org/documents/edl-v10.php
 *
 * Contributors:
 *    Richard Maxwell - connection lifecycle tests
 *******************************************************************************/

package org.eclipse.paho.mqttv5.client.test.lifecycle;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.net.SocketFactory;

import org.eclipse.paho.mqttv5.client.IMqttMessageListener;
import org.eclipse.paho.mqttv5.client.IMqttToken;
import org.eclipse.paho.mqttv5.client.MqttActionListener;
import org.eclipse.paho.mqttv5.client.MqttAsyncClient;
import org.eclipse.paho.mqttv5.client.MqttCallback;
import org.eclipse.paho.mqttv5.client.MqttConnectionOptions;
import org.eclipse.paho.mqttv5.client.MqttDisconnectResponse;
import org.eclipse.paho.mqttv5.client.persist.MemoryPersistence;
import org.eclipse.paho.mqttv5.common.MqttException;
import org.eclipse.paho.mqttv5.common.MqttMessage;
import org.eclipse.paho.mqttv5.common.MqttSubscription;
import org.eclipse.paho.mqttv5.common.packet.MqttProperties;
import org.junit.After;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

/**
 * Connection lifecycle when the peer drops connections, against a scripted
 * peer on the loopback interface (no broker).
 * <p>
 * A failed connect must not leave its connection task or any worker running,
 * a client on a shared bounded executor must still connect after failed
 * attempts, and automatic reconnect must keep trying after reconnect attempts
 * that the peer drops. A callback that is still busy when the client connects
 * again must not disturb the new connection. Each test runs with a shared executor passed to the
 * client and with the client's own threads.
 * <p>
 * The leaked-worker and reconnect checks also cover races that depend on
 * thread timing; they repeat the scenario, so a regression is very likely,
 * not certain, to be caught.
 */
@RunWith(Parameterized.class)
public class ConnectionLifecycleTest {

	private static final int POOL_THREADS = 6;
	private static final long CONNECT_DEADLINE = 4000;
	private static final long SETTLE_DEADLINE = 3000;
	private static final long RECONNECT_DEADLINE = 30000;
	private static final byte[] CONNACK = { 0x20, 3, 0, 0, 0 };
	private static final String INTERNAL = "org.eclipse.paho.mqttv5.client.internal.";

	@Parameters(name = "{0}")
	public static Collection<Object[]> parameters() {
		return Arrays.asList(new Object[][] { { "shared executor", Boolean.TRUE }, { "own threads", Boolean.FALSE } });
	}

	private final String variant;
	private final boolean sharedExecutor;
	private final List<MqttAsyncClient> clients = new ArrayList<MqttAsyncClient>();
	private ScheduledThreadPoolExecutor executor;
	private ScriptedPeer peer;

	public ConnectionLifecycleTest(String variant, boolean sharedExecutor) {
		this.variant = variant;
		this.sharedExecutor = sharedExecutor;
	}

	@After
	public void tearDown() {
		for (MqttAsyncClient client : clients) {
			try {
				client.disconnectForcibly(100, 1000, false);
			} catch (Throwable ignored) {
				// already disconnected
			}
		}
		if (peer != null) {
			peer.close();
		}
		if (executor != null) {
			executor.shutdownNow();
		}
	}

	/**
	 * A peer that closes every connection at once: each connect fails, and no
	 * connection task stays blocked in CommsReceiver.start and no worker of the
	 * client stays running.
	 */
	@Test
	public void connectFailsCleanlyWhenPeerClosesImmediately() throws Exception {
		peer = new ScriptedPeer();
		for (int attempt = 1; attempt <= 10; attempt++) {
			peer.script.add(Behaviour.DROP);
			String clientId = "lifecycle-drop-" + attempt + "-" + suffix();
			MqttAsyncClient client = newClient(clientId);
			try {
				client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
				fail("connect to a peer that closes the connection succeeded");
			} catch (MqttException expected) {
				// the connection was lost
			}
			assertNoLeftovers(clientId, "attempt " + attempt);
			client.close(true);
		}
		assertEquals("connections accepted by the peer", 10, peer.accepted.get());
		assertTrue("peer failure: " + peer.failure.get(), peer.failure.get() == null);
	}

	/**
	 * Failed and healthy connects alternate: every healthy connect succeeds, and
	 * no failed attempt leaves a connection task or worker behind (on a shared
	 * executor this would hold one of its threads).
	 */
	@Test
	public void healthyConnectsSucceedAfterFailedAttempts() throws Exception {
		peer = new ScriptedPeer();
		for (int round = 1; round <= 6; round++) {
			peer.script.add(Behaviour.DROP);
			String failedId = "lifecycle-failed-" + round + "-" + suffix();
			MqttAsyncClient failed = newClient(failedId);
			try {
				failed.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
				fail("connect to a peer that closes the connection succeeded");
			} catch (MqttException expected) {
				// the connection was lost
			}
			assertNoLeftovers(failedId, "round " + round);
			failed.close(true);

			peer.script.add(Behaviour.HOLD);
			MqttAsyncClient healthy = newClient("lifecycle-healthy-" + round + "-" + suffix());
			try {
				healthy.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
			} catch (MqttException e) {
				throw new AssertionError("round " + round + ": healthy connect failed (" + poolState() + ")", e);
			}
			healthy.disconnectForcibly(100, 1000, false);
			healthy.close(true);
		}
		assertTrue("peer failure: " + peer.failure.get(), peer.failure.get() == null);
	}

	/**
	 * After the connection is lost, the peer drops three reconnect attempts and
	 * then accepts: automatic reconnect must keep trying and reconnect.
	 */
	@Test
	public void automaticReconnectSucceedsAfterDroppedAttempts() throws Exception {
		peer = new ScriptedPeer();
		peer.script.add(Behaviour.HEALTHY_THEN_DROP);
		peer.script.add(Behaviour.DROP);
		peer.script.add(Behaviour.DROP);
		peer.script.add(Behaviour.DROP);
		peer.script.add(Behaviour.HOLD);
		Events events = new Events();
		MqttAsyncClient client = newClient("lifecycle-reconnect-" + suffix());
		client.setCallback(events);
		client.connect(options(true)).waitForCompletion(CONNECT_DEADLINE);

		long end = System.currentTimeMillis() + RECONNECT_DEADLINE;
		while (System.currentTimeMillis() < end && events.reconnects.get() == 0) {
			Thread.sleep(50);
		}
		assertTrue("peer failure: " + peer.failure.get(), peer.failure.get() == null);
		assertEquals("initial connections", 1, events.initial.get());
		assertTrue("no automatic reconnect within " + RECONNECT_DEADLINE / 1000 + " s; peer accepted "
				+ peer.accepted.get() + " connections; " + poolState(), events.reconnects.get() > 0);
	}

	/**
	 * The client connects again while its callback thread is still busy with a
	 * message of the lost connection, and has a completion to deliver after it:
	 * the reconnect must complete.
	 */
	@Test
	public void completionDeliveredDuringReconnectDoesNotStopIt() throws Exception {
		peer = new ScriptedPeer();
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = connectAndAwaitMessage(callback);
		client.publish("topic", new byte[1], 1, false).waitForCompletion(CONNECT_DEADLINE);
		loseConnection(callback);

		IMqttToken connect = client.connect(options(false));
		Thread.sleep(500); // the connection task now waits for the callback thread
		callback.release.countDown();
		assertConnected(client, connect);
	}

	/**
	 * As before, but the busy callback thread acknowledges its QoS 1 message
	 * when it ends. That belongs to the lost connection and must not be sent on,
	 * or stop, the new one.
	 */
	@Test
	public void acknowledgementDuringReconnectDoesNotStopIt() throws Exception {
		peer = new ScriptedPeer();
		peer.qos = 1;
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = connectAndAwaitMessage(callback);
		loseConnection(callback);

		IMqttToken connect = client.connect(options(false));
		Thread.sleep(500);
		callback.release.countDown();
		assertConnected(client, connect);
		assertFalse("the acknowledgement was sent on the new connection: " + peer.packets,
				peer.packets.contains("2:PUBACK"));
	}

	/**
	 * The application acknowledges a message itself after the connection was
	 * lost: the next connect must complete.
	 */
	@Test
	public void manualAcknowledgementAfterLossDoesNotStopReconnect() throws Exception {
		peer = new ScriptedPeer();
		peer.qos = 1;
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		BusyCallback callback = new BusyCallback();
		callback.release.countDown();
		MqttAsyncClient client = newClient("lifecycle-manual-" + suffix());
		client.setManualAcks(true);
		client.setCallback(callback);
		client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
		assertTrue("no message arrived", callback.arrived.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		loseConnection(callback);

		client.messageArrivedComplete(1, 1);
		assertConnected(client, client.connect(options(false)));
	}

	/**
	 * The connection task waits for a busy callback thread when its attempt is
	 * ended by a disconnect and the client connects again: it must not send its
	 * CONNECT on the new connection, and must be reported once, as failed.
	 */
	@Test
	public void endedAttemptDoesNotSendConnectOnNewConnection() throws Exception {
		peer = new ScriptedPeer();
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = connectAndAwaitMessage(callback);
		loseConnection(callback);

		Result ended = new Result();
		client.connect(options(false), null, ended);
		Thread.sleep(500); // the connection task now waits for the callback thread
		client.disconnectForcibly(1, 1, true);
		assertTrue("the ended connect was not reported", ended.reported.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		IMqttToken connect = client.connect(options(false));
		Thread.sleep(500);
		callback.release.countDown();

		assertConnected(client, connect);
		assertEquals("successes reported for the ended connect", 0, ended.successes.get());
		assertEquals("failures reported for the ended connect", 1, ended.failures.get());
	}

	/**
	 * The socket of a connect opens only after the client was disconnected: it
	 * must be closed, and no worker may be left on it.
	 */
	@Test
	public void connectionOpenedAfterDisconnectIsClosed() throws Exception {
		peer = new ScriptedPeer();
		String clientId = "lifecycle-late-" + suffix();
		MqttAsyncClient client = newClient(clientId);
		LateSocketFactory sockets = new LateSocketFactory();
		MqttConnectionOptions options = options(false);
		options.setSocketFactory(sockets);
		Result ended = new Result();
		client.connect(options, null, ended);
		assertTrue("the socket was not opened", sockets.connecting.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		client.disconnectForcibly(1, 1, true);
		assertTrue("the ended connect was not reported", ended.reported.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));

		sockets.release.countDown();
		Thread.sleep(300);
		assertNoLeftovers(clientId, "socket opened after the disconnect");
		assertFalse("the client is connected", client.isConnected());
		assertFalse("the ended connect sent its CONNECT: " + peer.packets, peer.packets.contains("1:CONNECT"));
	}

	/**
	 * disconnected() waits for a new connect that is refused. It runs on a worker
	 * of the lost connection, which the failed connect must not wait for.
	 */
	@Test
	public void failedConnectFromDisconnectedEndsPromptly() throws Exception {
		peer = new ScriptedPeer();
		peer.script.add(Behaviour.HEALTHY_THEN_DROP);
		final MqttAsyncClient client = newClient("lifecycle-callback-" + suffix());
		final CountDownLatch returned = new CountDownLatch(1);
		final AtomicReference<Long> elapsed = new AtomicReference<Long>();
		client.setCallback(new Base() {
			@Override
			public void disconnected(MqttDisconnectResponse response) {
				peer.close();
				long started = System.nanoTime();
				try {
					client.connect(options(false)).waitForCompletion();
				} catch (MqttException expected) {
					elapsed.set(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started));
				}
				returned.countDown();
			}
		});
		client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
		assertTrue("connect() did not end within 25 s", returned.await(25, TimeUnit.SECONDS));
		assertTrue("the connect did not fail", elapsed.get() != null);
		assertTrue("the failed connect took " + elapsed.get() + " ms", elapsed.get() < CONNECT_DEADLINE);
	}

	/** A sender that fails after the shutdown has stopped waiting for it must not end the next connection. */
	@Test
	public void lateFailureOfSenderKeepsNewConnection() throws Exception {
		lateFailureOfWorker(true);
	}

	/** As above, for a receiver. */
	@Test
	public void lateFailureOfReceiverKeepsNewConnection() throws Exception {
		lateFailureOfWorker(false);
	}

	private void lateFailureOfWorker(boolean sender) throws Exception {
		peer = new ScriptedPeer();
		peer.qos = 1;
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		final MqttAsyncClient client = newClient("lifecycle-callback-" + suffix());
		StuckSocketFactory sockets = new StuckSocketFactory();
		BusyCallback callback = new BusyCallback();
		client.setCallback(callback);
		MqttConnectionOptions options = options(false);
		options.setSocketFactory(sockets);
		client.connect(options).waitForCompletion(CONNECT_DEADLINE);
		assertTrue("no message arrived", callback.arrived.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		if (sender) {
			sockets.holdWrite = true;
			callback.release.countDown(); // the sender now writes the acknowledgement
			assertTrue("the sender is not stuck", sockets.stuck.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		} else {
			sockets.holdRead = true; // stuck when the shutdown closes the socket
			callback.release.countDown();
		}
		Thread disconnect = new Thread() {
			@Override
			public void run() {
				try {
					client.disconnectForcibly(1, 1, true);
				} catch (MqttException ignored) {
					// seen below
				}
			}
		};
		disconnect.setDaemon(true);
		disconnect.start();
		disconnect.join(20000);
		assertTrue("the worker is not stuck", sockets.stuck.getCount() == 0);
		assertFalse("the shutdown waits for the stuck worker", disconnect.isAlive());
		client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
		sockets.release.countDown();
		Thread.sleep(1500);
		assertTrue("the worker of the earlier connection ended the new one", client.isConnected());
	}

	/** A disconnect waits for messageArrived() to end, and the message is acknowledged. */
	@Test
	public void disconnectWaitsForRunningCallback() throws Exception {
		peer = new ScriptedPeer();
		peer.qos = 1;
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		final CountDownLatch arrived = new CountDownLatch(1);
		final CountDownLatch delivered = new CountDownLatch(1);
		MqttAsyncClient client = newClient("lifecycle-callback-" + suffix());
		client.setCallback(new Base() {
			@Override
			public void messageArrived(String topic, MqttMessage message) {
				arrived.countDown();
				long end = System.currentTimeMillis() + 1000;
				while (System.currentTimeMillis() < end) {
					try {
						Thread.sleep(10);
					} catch (InterruptedException ignored) {
						// keep working
					}
				}
				delivered.countDown();
			}
		});
		client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
		assertTrue("no message arrived", arrived.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		client.disconnect().waitForCompletion(CONNECT_DEADLINE);
		assertEquals("messageArrived() calls still running when the disconnect completed", 0, delivered.getCount());
		long end = System.currentTimeMillis() + CONNECT_DEADLINE;
		while (!peer.packets.contains("1:PUBACK") && System.currentTimeMillis() < end) {
			Thread.sleep(10);
		}
		assertTrue("the message was not acknowledged: " + peer.packets, peer.packets.contains("1:PUBACK"));
	}

	/** A disconnect waits for messageArrived() only for the quiesce time. */
	@Test
	public void disconnectStopsWaitingForCallbackAfterQuiesceTime() throws Exception {
		peer = new ScriptedPeer();
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = connectAndAwaitMessage(callback);
		client.disconnect(500).waitForCompletion(CONNECT_DEADLINE);
		callback.release.countDown();
	}

	/** A listener ends with an exception while a disconnect waits for it: that wait must end too. */
	@Test
	public void disconnectEndsWhenRunningCallbackThrows() throws Exception {
		final BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = subscribed(callback, new IMqttMessageListener() {
			public void messageArrived(String topic, MqttMessage message) {
				callback.messageArrived(topic, message);
				throw new IllegalStateException("test");
			}
		}, "t");
		IMqttToken disconnect = client.disconnect(4 * CONNECT_DEADLINE);
		Thread.sleep(300);
		callback.release.countDown();
		disconnect.waitForCompletion(CONNECT_DEADLINE);
	}

	/** disconnectForcibly() in messageArrived() must not wait for that call to end. */
	@Test
	public void disconnectForciblyInCallbackDoesNotWaitForItself() throws Exception {
		peer = new ScriptedPeer();
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		final MqttAsyncClient client = newClient("lifecycle-forcibly-" + suffix());
		final CountDownLatch returned = new CountDownLatch(1);
		client.setCallback(new Base() {
			@Override
			public void messageArrived(String topic, MqttMessage message) throws Exception {
				client.disconnectForcibly(4 * CONNECT_DEADLINE, 1000, true);
				returned.countDown();
			}
		});
		client.connect(options(false));
		assertTrue("disconnectForcibly() waited for its own caller",
				returned.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
	}

	/** The connection is lost while a message is delivered: each listener that matches still gets it. */
	@Test
	public void messageReachesAllListeners() throws Exception {
		final AtomicInteger called = new AtomicInteger();
		final BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = subscribed(callback, new IMqttMessageListener() {
			public void messageArrived(String topic, MqttMessage message) {
				called.incrementAndGet();
				callback.messageArrived(topic, message);
			}
		}, "t", "+", "#");
		loseConnection(callback);
		callback.release.countDown();
		Thread.sleep(1000);
		assertEquals("listeners called", 3, called.get());
	}

	/** A listener of the lost connection throws while the client connects again: that must not end the new connect. */
	@Test
	public void lateExceptionOfListenerKeepsNewConnection() throws Exception {
		final BusyCallback callback = new BusyCallback();
		MqttAsyncClient client = subscribed(callback, new IMqttMessageListener() {
			public void messageArrived(String topic, MqttMessage message) {
				callback.messageArrived(topic, message);
				throw new IllegalStateException("test");
			}
		}, "t");
		loseConnection(callback);
		IMqttToken connect = client.connect(options(false));
		Thread.sleep(500);
		callback.release.countDown();
		assertConnected(client, connect);
	}

	// ----------------------------------------------------------------------------------------

	private MqttAsyncClient subscribed(BusyCallback callback, IMqttMessageListener listener, String... filters) throws Exception {
		peer = new ScriptedPeer();
		peer.publish = new CountDownLatch(1);
		peer.script.add(Behaviour.PUBLISH_THEN_DROP);
		MqttAsyncClient client = newClient("lifecycle-callback-" + suffix());
		client.setCallback(callback);
		client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
		for (String filter : filters) {
			client.subscribe(new MqttSubscription(filter, 0), null, null, listener, new MqttProperties())
					.waitForCompletion(CONNECT_DEADLINE);
		}
		peer.publish.countDown();
		assertTrue("no message arrived", callback.arrived.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		return client;
	}

	private static class Base implements MqttCallback {
		public void messageArrived(String topic, MqttMessage message) throws Exception {
		}

		public void disconnected(MqttDisconnectResponse response) {
		}

		public void connectComplete(boolean reconnect, String serverURI) {
		}

		public void mqttErrorOccurred(MqttException exception) {
		}

		public void deliveryComplete(IMqttToken token) {
		}

		public void authPacketArrived(int reasonCode, MqttProperties properties) {
		}
	}

	/** Sockets whose write, or read after closing, gets stuck until the release and then fails. */
	private static final class StuckSocketFactory extends SocketFactory {
		final CountDownLatch stuck = new CountDownLatch(1);
		final CountDownLatch release = new CountDownLatch(1);
		volatile boolean holdRead;
		volatile boolean holdWrite;

		@Override
		public Socket createSocket() {
			return new Socket() {
				@Override
				public InputStream getInputStream() throws IOException {
					return new FilterInputStream(super.getInputStream()) {
						@Override
						public int read() throws IOException {
							try {
								int read = super.read();
								if (read >= 0 || !holdRead) {
									return read;
								}
							} catch (IOException e) {
								if (!holdRead) {
									throw e;
								}
							}
							// The socket was closed
							stuck.countDown();
							awaitUninterruptibly(release);
							return 0; // not an MQTT packet
						}
					};
				}

				@Override
				public OutputStream getOutputStream() throws IOException {
					return new FilterOutputStream(super.getOutputStream()) {
						@Override
						public void write(byte[] bytes, int offset, int length) throws IOException {
							if (holdWrite) {
								stuck.countDown();
								awaitUninterruptibly(release);
								throw new IOException("test");
							}
							out.write(bytes, offset, length);
						}
					};
				}
			};
		}

		@Override
		public Socket createSocket(String host, int port) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Socket createSocket(String host, int port, InetAddress localHost, int localPort) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Socket createSocket(InetAddress host, int port) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) {
			throw new UnsupportedOperationException();
		}
	}

	private MqttAsyncClient connectAndAwaitMessage(BusyCallback callback) throws Exception {
		MqttAsyncClient client = newClient("lifecycle-busy-" + suffix());
		client.setCallback(callback);
		client.connect(options(false)).waitForCompletion(CONNECT_DEADLINE);
		assertTrue("no message arrived", callback.arrived.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
		return client;
	}

	private void loseConnection(BusyCallback callback) throws InterruptedException {
		peer.drop.countDown();
		assertTrue("the lost connection was not reported",
				callback.lost.await(CONNECT_DEADLINE, TimeUnit.MILLISECONDS));
	}

	/**
	 * The connect completes, the connection works in both directions, and no
	 * connection received more than one CONNECT.
	 */
	private void assertConnected(MqttAsyncClient client, IMqttToken connect) throws Exception {
		try {
			connect.waitForCompletion(CONNECT_DEADLINE);
			client.publish("topic", new byte[1], 1, false).waitForCompletion(CONNECT_DEADLINE);
		} catch (MqttException e) {
			throw new AssertionError(variant + ": the client did not connect again; packets " + peer.packets, e);
		}
		for (int n = 1; n <= peer.accepted.get(); n++) {
			assertTrue("connection " + n + " received more than one CONNECT: " + peer.packets,
					Collections.frequency(peer.packets, n + ":CONNECT") <= 1);
		}
		assertTrue("the client is not connected", client.isConnected());
	}

	private MqttAsyncClient newClient(String clientId) throws MqttException {
		if (sharedExecutor && executor == null) {
			final AtomicInteger n = new AtomicInteger();
			executor = new ScheduledThreadPoolExecutor(POOL_THREADS, new ThreadFactory() {
				public Thread newThread(Runnable r) {
					Thread t = new Thread(r, "lifecycle-pool-" + n.incrementAndGet());
					t.setDaemon(true);
					return t;
				}
			});
		}
		MqttAsyncClient client = sharedExecutor
				? new MqttAsyncClient(peer.uri(), clientId, new MemoryPersistence(), null, (ScheduledExecutorService) executor)
				: new MqttAsyncClient(peer.uri(), clientId, new MemoryPersistence());
		clients.add(client);
		return client;
	}

	private static MqttConnectionOptions options(boolean reconnect) {
		MqttConnectionOptions options = new MqttConnectionOptions();
		options.setAutomaticReconnect(reconnect);
		if (reconnect) {
			options.setAutomaticReconnectDelay(1, 2);
		}
		options.setConnectionTimeout(10);
		options.setKeepAliveInterval(60);
		return options;
	}

	/**
	 * Waits until the failed client has no connection task blocked in
	 * CommsReceiver.start and, on the shared executor, no busy thread, or on its
	 * own threads, no live worker thread.
	 */
	private void assertNoLeftovers(String clientId, String where) throws InterruptedException {
		long end = System.currentTimeMillis() + SETTLE_DEADLINE;
		String leftover;
		do {
			leftover = leftover(clientId);
			if (leftover == null) {
				return;
			}
			Thread.sleep(20);
		} while (System.currentTimeMillis() < end);
		fail(variant + ", " + where + ": " + leftover + " " + SETTLE_DEADLINE + " ms after the failed connect");
	}

	private String leftover(String clientId) {
		for (Map.Entry<Thread, StackTraceElement[]> e : Thread.getAllStackTraces().entrySet()) {
			Thread t = e.getKey();
			if (!t.isAlive()) {
				continue;
			}
			if (t.getName().equals("MQTT Con: " + clientId)) {
				for (StackTraceElement frame : e.getValue()) {
					if (frame.getClassName().equals(INTERNAL + "CommsReceiver") && frame.getMethodName().equals("start")) {
						return "connection task blocked in CommsReceiver.start";
					}
				}
			}
			if (!sharedExecutor && (t.getName().equals("MQTT Rec: " + clientId) || t.getName().equals("MQTT Snd: " + clientId)
					|| t.getName().equals("MQTT Call: " + clientId) || t.getName().equals("MQTT Con: " + clientId))) {
				return "thread '" + t.getName() + "' still alive";
			}
		}
		if (sharedExecutor && executor.getActiveCount() > 0) {
			return "executor threads still busy (" + poolState() + ")";
		}
		return null;
	}

	private String poolState() {
		return executor == null ? variant
				: "executor active=" + executor.getActiveCount() + "/" + POOL_THREADS + " queued=" + executor.getQueue().size();
	}

	private static String suffix() {
		return Long.toString(System.nanoTime() % 100000);
	}

	private static final class Events implements MqttCallback {
		final AtomicInteger initial = new AtomicInteger();
		final AtomicInteger reconnects = new AtomicInteger();

		public void connectComplete(boolean reconnect, String serverURI) {
			(reconnect ? reconnects : initial).incrementAndGet();
		}

		public void disconnected(MqttDisconnectResponse response) {
		}

		public void mqttErrorOccurred(MqttException exception) {
		}

		public void messageArrived(String topic, MqttMessage message) {
		}

		public void deliveryComplete(IMqttToken token) {
		}

		public void authPacketArrived(int reasonCode, MqttProperties properties) {
		}
	}

	/** Callback that stays in messageArrived() until it is released, also if its thread is interrupted. */
	private static final class BusyCallback implements MqttCallback {
		final CountDownLatch arrived = new CountDownLatch(1);
		final CountDownLatch release = new CountDownLatch(1);
		final CountDownLatch lost = new CountDownLatch(1);

		public void messageArrived(String topic, MqttMessage message) {
			arrived.countDown();
			awaitUninterruptibly(release);
		}

		public void disconnected(MqttDisconnectResponse response) {
			lost.countDown();
		}

		public void connectComplete(boolean reconnect, String serverURI) {
		}

		public void mqttErrorOccurred(MqttException exception) {
		}

		public void deliveryComplete(IMqttToken token) {
		}

		public void authPacketArrived(int reasonCode, MqttProperties properties) {
		}
	}

	private static final class Result implements MqttActionListener {
		final AtomicInteger successes = new AtomicInteger();
		final AtomicInteger failures = new AtomicInteger();
		final CountDownLatch reported = new CountDownLatch(1);

		public void onSuccess(IMqttToken token) {
			successes.incrementAndGet();
			reported.countDown();
		}

		public void onFailure(IMqttToken token, Throwable exception) {
			failures.incrementAndGet();
			reported.countDown();
		}
	}

	/** Creates sockets that connect only when released. */
	private static final class LateSocketFactory extends SocketFactory {
		final CountDownLatch connecting = new CountDownLatch(1);
		final CountDownLatch release = new CountDownLatch(1);

		@Override
		public Socket createSocket() {
			return new Socket() {
				@Override
				public void connect(SocketAddress endpoint, int timeout) throws IOException {
					connecting.countDown();
					awaitUninterruptibly(release);
					super.connect(endpoint, timeout);
				}
			};
		}

		@Override
		public Socket createSocket(String host, int port) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Socket createSocket(String host, int port, InetAddress localHost, int localPort) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Socket createSocket(InetAddress host, int port) {
			throw new UnsupportedOperationException();
		}

		@Override
		public Socket createSocket(InetAddress address, int port, InetAddress localAddress, int localPort) {
			throw new UnsupportedOperationException();
		}
	}

	private static void awaitUninterruptibly(CountDownLatch latch) {
		long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
		boolean interrupted = false;
		while (System.nanoTime() < end) {
			try {
				latch.await(60, TimeUnit.SECONDS);
				break;
			} catch (InterruptedException e) {
				interrupted = true;
			}
		}
		if (interrupted) {
			Thread.currentThread().interrupt();
		}
	}

	private enum Behaviour {
		/** Close the connection at once. */
		DROP,
		/** Accept CONNECT with a CONNACK and keep the connection until the client closes it. */
		HOLD,
		/** Accept CONNECT with a CONNACK, then close the connection after 300 ms. */
		HEALTHY_THEN_DROP,
		/** Accept CONNECT with a CONNACK, send a PUBLISH, and close the connection when told to. */
		PUBLISH_THEN_DROP
	}

	/**
	 * Loopback peer that serves the n-th accepted connection with the n-th
	 * scripted behaviour, and HOLD once the script is used up.
	 */
	private static final class ScriptedPeer {
		final ServerSocket server;
		final Queue<Behaviour> script = new ConcurrentLinkedQueue<Behaviour>();
		final AtomicInteger accepted = new AtomicInteger();
		final AtomicReference<Throwable> failure = new AtomicReference<Throwable>();
		/** The CONNECT, PUBLISH and PUBACK packets received, as connection number and type. */
		final Queue<String> packets = new ConcurrentLinkedQueue<String>();
		/** Ends the connections that are served with PUBLISH_THEN_DROP. */
		final CountDownLatch drop = new CountDownLatch(1);
		/** PUBLISH_THEN_DROP sends its PUBLISH when this has been counted down. */
		volatile CountDownLatch publish = new CountDownLatch(0);
		volatile int qos;
		volatile boolean closed;

		ScriptedPeer() throws IOException {
			server = new ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"));
			daemon("lifecycle-peer", new Runnable() {
				public void run() {
					acceptLoop();
				}
			});
		}

		String uri() {
			return "tcp://127.0.0.1:" + server.getLocalPort();
		}

		void acceptLoop() {
			while (!closed) {
				try {
					final Socket socket = server.accept();
					final int number = accepted.incrementAndGet();
					Behaviour next = script.poll();
					final Behaviour behaviour = next == null ? Behaviour.HOLD : next;
					daemon("lifecycle-peer-connection", new Runnable() {
						public void run() {
							serve(socket, number, behaviour);
						}
					});
				} catch (IOException e) {
					if (!closed) {
						failure.compareAndSet(null, e);
					}
				}
			}
		}

		void serve(Socket socket, int number, Behaviour behaviour) {
			try {
				if (behaviour == Behaviour.DROP) {
					return;
				}
				socket.setSoTimeout(1000);
				readConnect(socket.getInputStream());
				packets.add(number + ":CONNECT");
				socket.getOutputStream().write(CONNACK);
				socket.getOutputStream().flush();
				if (behaviour == Behaviour.HEALTHY_THEN_DROP) {
					Thread.sleep(300);
					return;
				}
				hold(socket, number, behaviour == Behaviour.PUBLISH_THEN_DROP);
			} catch (IOException e) {
				// the client closed or reset the connection
			} catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			} finally {
				try {
					socket.close();
				} catch (IOException ignored) {
					// closing
				}
			}
		}

		/** Reads packets, and acknowledges a SUBSCRIBE and a QoS 1 PUBLISH, until the connection ends or is to be dropped. */
		private void hold(Socket socket, int number, boolean publishThenDrop) throws IOException {
			boolean published = !publishThenDrop;
			InputStream in = socket.getInputStream();
			long end = System.currentTimeMillis() + 60000;
			while (!closed && System.currentTimeMillis() < end && !(publishThenDrop && drop.getCount() == 0)) {
				if (!published && publish.getCount() == 0) {
					published = true;
					socket.getOutputStream().write(qos == 0 ? new byte[] { 0x30, 5, 0, 1, 't', 0, 'x' }
							: new byte[] { 0x32, 7, 0, 1, 't', 0, 1, 0, 'x' });
					socket.getOutputStream().flush();
				}
				int header;
				socket.setSoTimeout(50);
				try {
					header = in.read();
				} catch (SocketTimeoutException ignored) {
					continue; // keep holding the connection
				}
				if (header < 0) {
					return;
				}
				socket.setSoTimeout(1000);
				byte[] body = readBody(in);
				if (header >> 4 == 1) {
					packets.add(number + ":CONNECT");
				} else if (header >> 4 == 4) {
					packets.add(number + ":PUBACK");
				} else if (header >> 4 == 8) {
					socket.getOutputStream().write(new byte[] { (byte) 0x90, 4, body[0], body[1], 0, 0 });
					socket.getOutputStream().flush();
				} else if (header >> 4 == 3) {
					packets.add(number + ":PUBLISH");
					if ((header & 6) == 2) {
						int id = 2 + ((body[0] & 255) << 8 | body[1] & 255);
						socket.getOutputStream().write(new byte[] { 0x40, 2, body[id], body[id + 1] });
						socket.getOutputStream().flush();
					}
				}
			}
		}

		static void readConnect(InputStream in) throws IOException {
			int header = in.read();
			if (header < 0 || header >> 4 != 1) {
				throw new IOException("expected CONNECT, got header " + header);
			}
			readBody(in);
		}

		private static byte[] readBody(InputStream in) throws IOException {
			int length = 0;
			int multiplier = 1;
			int b;
			do {
				b = in.read();
				if (b < 0 || multiplier > 2097152) {
					throw new IOException("bad remaining length");
				}
				length += (b & 127) * multiplier;
				multiplier *= 128;
			} while ((b & 128) != 0);
			byte[] body = new byte[length];
			int offset = 0;
			while (offset < length) {
				int read = in.read(body, offset, length - offset);
				if (read < 0) {
					throw new EOFException("truncated packet");
				}
				offset += read;
			}
			return body;
		}

		void close() {
			closed = true;
			try {
				server.close();
			} catch (IOException ignored) {
				// closing
			}
		}

		private static void daemon(String name, Runnable task) {
			Thread thread = new Thread(task, name);
			thread.setDaemon(true);
			thread.start();
		}
	}
}
