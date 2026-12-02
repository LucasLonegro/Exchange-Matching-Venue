package io.lmb.marketdata;

import io.grpc.ChannelCredentials;
import io.grpc.Grpc;
import io.grpc.InsecureChannelCredentials;
import io.grpc.ManagedChannel;
import io.grpc.StatusRuntimeException;
import io.grpc.TlsChannelCredentials;
import io.lmb.proto.marketdata.MarketDataGrpc;
import io.lmb.proto.marketdata.MarketDataUpdate;
import io.lmb.proto.marketdata.SubscribeRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** gRPC over TLS and mutual TLS for {@link MarketDataPublisher}, with throwaway certificates from openssl. */
class MarketDataTlsTest
{
    @TempDir
    Path dir;

    private final List<AutoCloseable> closeables = new ArrayList<>();
    private final List<ManagedChannel> channels = new ArrayList<>();

    @AfterEach
    void tearDown() throws Exception
    {
        for (final ManagedChannel c : channels)
        {
            c.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        }
        for (int i = closeables.size() - 1; i >= 0; i--)
        {
            closeables.get(i).close();
        }
    }

    private void openssl(final String... args) throws Exception
    {
        final Process p = new ProcessBuilder(List.of(args)).directory(dir.toFile()).redirectErrorStream(true).start();
        final String out = new String(p.getInputStream().readAllBytes());
        if (!p.waitFor(30, TimeUnit.SECONDS) || p.exitValue() != 0)
        {
            throw new IllegalStateException(String.join(" ", args) + " failed: " + out);
        }
    }

    private void certificates() throws Exception
    {
        Assumptions.assumeTrue(new File("/usr/bin/openssl").canExecute() || new File("/usr/local/bin/openssl").canExecute(),
            "openssl not installed");
        Files.writeString(dir.resolve("server.ext"), "subjectAltName=DNS:localhost,IP:127.0.0.1\n");
        Files.writeString(dir.resolve("client.ext"), "extendedKeyUsage=clientAuth\n");
        openssl("openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
            "-keyout", "ca.key", "-out", "ca.pem", "-days", "2", "-subj", "/CN=lmb-md-test-ca");
        for (final String who : List.of("server", "client"))
        {
            openssl("openssl", "req", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:P-256", "-nodes",
                "-keyout", who + ".key", "-out", who + ".csr", "-subj", "/CN=" + (who.equals("server") ? "localhost" : "md-client"));
            openssl("openssl", "x509", "-req", "-in", who + ".csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial",
                "-out", who + ".pem", "-days", "2", "-extfile", who + ".ext");
        }
    }

    private MarketDataPublisher startPublisher(final String clientCa) throws Exception
    {
        final VenueDriver v = TestSupport.venueWithSymbols(2);
        v.randomSession(0, new int[] {1, 2}, 11, 20);
        final MdConfig c = TestSupport.config(0, v.venue.shardCount(), TestSupport.ports(), false, null);
        c.tlsCertChain = dir.resolve("server.pem").toString();
        c.tlsPrivateKey = dir.resolve("server.key").toString();
        c.tlsClientCa = clientCa;
        final MarketDataPublisher p = new MarketDataPublisher(c, v.venue);
        closeables.add(p);
        p.start();
        TestSupport.await("publisher ready", 10_000, () -> p.engine().isCaughtUp());
        return p;
    }

    private GrpcSubscribeTest.Client subscribe(final int port, final ChannelCredentials creds)
    {
        final ManagedChannel ch = Grpc.newChannelBuilderForAddress("localhost", port, creds).build();
        channels.add(ch);
        final GrpcSubscribeTest.Client client = new GrpcSubscribeTest.Client(0);
        MarketDataGrpc.newStub(ch).withDeadlineAfter(5, TimeUnit.SECONDS)
            .subscribe(SubscribeRequest.newBuilder().build(), client);
        return client;
    }

    private static void awaitFailure(final GrpcSubscribeTest.Client client)
    {
        TestSupport.await("subscription error", 5_000, () -> client.error != null);
        assertNotNull(client.error);
        assertInstanceOf(StatusRuntimeException.class, client.error);
    }

    @Test
    void serverTlsAcceptsTrustedClientAndRejectsPlaintextOrUntrusted() throws Exception
    {
        certificates();
        final MarketDataPublisher p = startPublisher(null);
        final File ca = dir.resolve("ca.pem").toFile();

        final GrpcSubscribeTest.Client trusted = subscribe(p.grpcPort(),
            TlsChannelCredentials.newBuilder().trustManager(ca).build());
        TestSupport.await("3 snapshots over TLS", 5_000, () -> trusted.count(MarketDataUpdate::hasSnapshot) == 3);
        assertEquals(3, trusted.count(MarketDataUpdate::hasSnapshot));

        awaitFailure(subscribe(p.grpcPort(), InsecureChannelCredentials.create()));
        awaitFailure(subscribe(p.grpcPort(), TlsChannelCredentials.create()));
    }

    @Test
    void mutualTlsRequiresClientCertificate() throws Exception
    {
        certificates();
        final MarketDataPublisher p = startPublisher(dir.resolve("ca.pem").toString());
        final File ca = dir.resolve("ca.pem").toFile();

        awaitFailure(subscribe(p.grpcPort(), TlsChannelCredentials.newBuilder().trustManager(ca).build()));

        final GrpcSubscribeTest.Client mtls = subscribe(p.grpcPort(), TlsChannelCredentials.newBuilder()
            .trustManager(ca)
            .keyManager(dir.resolve("client.pem").toFile(), dir.resolve("client.key").toFile())
            .build());
        TestSupport.await("3 snapshots over mTLS", 5_000, () -> mtls.count(MarketDataUpdate::hasSnapshot) == 3);
        assertEquals(3, mtls.count(MarketDataUpdate::hasSnapshot));
    }
}
