package fi.hsl.transitdata.stop.cancellations;

import fi.hsl.common.transitdata.TransitdataProperties;
import fi.hsl.common.transitdata.proto.InternalMessages;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.testcontainers.containers.MSSQLServerContainer;
import org.testcontainers.containers.PulsarContainer;
import org.testcontainers.utility.DockerImageName;

import java.io.File;
import java.io.InputStream;
import java.io.IOException;
import java.net.HttpURLConnection;
import java.net.ServerSocket;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * End-to-end test: runs {@link Main} as a separate process, configured only with environment variables as in AKS,
 * against a real SQL Server and a real Pulsar broker.
 */
public class StopCancellationSourceIT {
    private static final ZoneId TIMEZONE = ZoneId.of("Europe/Helsinki");
    // Same broker line as the pulsar-client version used by transitdata-common
    private static final DockerImageName PULSAR_IMAGE = DockerImageName.parse("apachepulsar/pulsar:3.0.7");
    private static final DockerImageName MSSQL_IMAGE = DockerImageName
            .parse("mcr.microsoft.com/mssql/server:2022-latest");

    private static PulsarContainer pulsar;
    private static MSSQLServerContainer<?> mssql;
    private static PulsarClient client;
    private static LocalDate today;

    private Process app;
    private Consumer<byte[]> outputConsumer;
    private String outputTopic;
    private int healthPort;

    @BeforeClass
    public static void startDependencies() throws Exception {
        pulsar = new PulsarContainer(PULSAR_IMAGE);
        pulsar.start();
        client = PulsarClient.builder().serviceUrl(pulsar.getPulsarBrokerUrl()).build();

        mssql = new MSSQLServerContainer<>(MSSQL_IMAGE).acceptLicense();
        mssql.start();
        today = LocalDate.now(TIMEZONE);
        execute(resource("/it-schema.sql"));
        execute(resource("/it-data.sql").replace("DAY0", today.toString()));
    }

    @AfterClass
    public static void stopDependencies() throws Exception {
        if (client != null) {
            client.close();
        }
        if (pulsar != null) {
            pulsar.stop();
        }
        if (mssql != null) {
            mssql.stop();
        }
    }

    @Before
    public void createConsumer() throws Exception {
        outputTopic = "persistent://public/default/stop-cancellation-" + UUID.randomUUID();
        outputConsumer = client.newConsumer().topic(outputTopic).subscriptionName("it-verifier")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
    }

    @After
    public void stopApplication() throws Exception {
        if (app != null) {
            app.destroyForcibly().waitFor(10, TimeUnit.SECONDS);
        }
        if (outputConsumer != null) {
            outputConsumer.close();
        }
    }

    private static String resource(String name) throws Exception {
        try (InputStream stream = StopCancellationSourceIT.class.getResourceAsStream(name)) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static String connectionString() {
        return "jdbc:sqlserver://" + mssql.getHost() + ":"
                + mssql.getMappedPort(MSSQLServerContainer.MS_SQL_SERVER_PORT) + ";user=" + mssql.getUsername()
                + ";password=" + mssql.getPassword();
    }

    private static void execute(String script) throws Exception {
        try (Connection connection = DriverManager.getConnection(connectionString());
                Statement statement = connection.createStatement()) {
            for (String sql : script.split(";\\s*\\n")) {
                statement.execute(sql);
            }
        }
    }

    private void startApplication() throws Exception {
        String classPath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        ProcessBuilder builder = new ProcessBuilder(
                Paths.get(System.getProperty("java.home"), "bin", "java").toString(), "-cp", classPath,
                Main.class.getName());
        URI broker = URI.create(pulsar.getPulsarBrokerUrl());
        try (ServerSocket socket = new ServerSocket(0)) {
            healthPort = socket.getLocalPort();
        }
        builder.environment()
                .putAll(Map.of("PULSAR_HOST", broker.getHost(), "PULSAR_PORT", String.valueOf(broker.getPort()),
                        "PULSAR_PRODUCER_TOPIC", outputTopic, "TRANSITDATA_PUBTRANS_CAT_CONN_STRING",
                        connectionString(), "DISRUPTION_ROUTE_ENABLED", "true", "QUERY_FUTURE_JOURNEYS_IN_DAYS", "3",
                        "POLLER_INTERVAL_SECS", "2", "HEALTH_ENABLED", "true", "HEALTH_PORT",
                        String.valueOf(healthPort)));
        builder.redirectErrorStream(true);
        builder.redirectOutput(new File("target", "stop-cancellation-source-it.log"));
        app = builder.start();
    }

    private InternalMessages.StopCancellations receive() throws Exception {
        Message<byte[]> message = outputConsumer.receive(60, TimeUnit.SECONDS);
        assertNotNull("no stop cancellation message, see target/stop-cancellation-source-it.log", message);
        assertEquals(TransitdataProperties.ProtobufSchema.StopCancellations.toString(),
                message.getProperty(TransitdataProperties.KEY_PROTOBUF_SCHEMA));
        assertTrue(Math.abs(System.currentTimeMillis() - message.getEventTime()) < TimeUnit.MINUTES.toMillis(5));
        return InternalMessages.StopCancellations.parseFrom(message.getData());
    }

    private static Set<String> stopIds(InternalMessages.StopCancellations message,
            InternalMessages.StopCancellations.Cause cause) {
        return message.getStopCancellationsList().stream().filter(cancellation -> cancellation.getCause() == cause)
                .map(InternalMessages.StopCancellations.StopCancellation::getStopId).collect(Collectors.toSet());
    }

    @Test
    public void closedStopsAndDetoursArePublishedAndWithdrawn() throws Exception {
        startApplication();

        InternalMessages.StopCancellations message = receive();

        assertEquals(3, message.getStopCancellationsCount());
        assertEquals(Collections.singleton("1002"),
                stopIds(message, InternalMessages.StopCancellations.Cause.CLOSED_STOP));
        assertEquals(new HashSet<>(Arrays.asList("1002", "1003")),
                stopIds(message, InternalMessages.StopCancellations.Cause.JOURNEY_PATTERN_DETOUR));
        for (InternalMessages.StopCancellations.StopCancellation cancellation : message.getStopCancellationsList()) {
            assertEquals(today.atStartOfDay(TIMEZONE).toEpochSecond(), cancellation.getValidFromUnixS());
            assertEquals(today.plusDays(5).atStartOfDay(TIMEZONE).toEpochSecond(), cancellation.getValidToUnixS());
            assertEquals(Collections.singletonList("100"), cancellation.getAffectedJourneyPatternIdsList());
        }

        assertEquals(1, message.getAffectedJourneyPatternsCount());
        InternalMessages.JourneyPattern pattern = message.getAffectedJourneyPatterns(0);
        assertEquals("100", pattern.getJourneyPatternId());
        assertEquals(Arrays.asList("1:1001", "2:1002", "3:1003", "4:1004"), pattern.getStopsList().stream()
                .map(stop -> stop.getStopSequence() + ":" + stop.getStopId()).collect(Collectors.toList()));
        List<String> trips = pattern.getTripsList().stream()
                .map(trip -> String.join(" ", trip.getTripId(), trip.getRouteId(), trip.getOperatingDay(),
                        trip.getStartTime(), String.valueOf(trip.getDirectionId())))
                .sorted().collect(Collectors.toList());
        assertEquals(Arrays.asList(
                "5000000000000001 1001 " + today.format(DateTimeFormatter.BASIC_ISO_DATE) + " 07:36:00 1",
                "5000000000000002 1001 " + today.plusDays(1).format(DateTimeFormatter.BASIC_ISO_DATE) + " 25:05:00 1"),
                trips);

        // An empty message must follow when everything is withdrawn, so that the processor can undo the cancellations
        execute("UPDATE OMM_Community.dbo.stop_controls SET stop_status = 'X' + stop_status;\n"
                + "UPDATE OMM_Community.dbo.deviation_cases SET valid_to = '2001-01-01'");
        try {
            InternalMessages.StopCancellations next = receive();
            for (int i = 0; i < 10 && next.getStopCancellationsCount() > 0; i++) {
                next = receive();
            }
            assertEquals(InternalMessages.StopCancellations.getDefaultInstance(), next);
        } finally {
            execute("UPDATE OMM_Community.dbo.stop_controls SET stop_status = SUBSTRING(stop_status, 2, 50);\n"
                    + "UPDATE OMM_Community.dbo.deviation_cases SET valid_to = DATEADD(DAY, 5, '" + today
                    + "') WHERE deviation_case_id = 1");
        }
    }

    @Test
    public void healthCheckFailsAfterSqlErrorSoThatKubernetesRestartsThePod() throws Exception {
        startApplication();
        receive();
        assertEquals(200, healthStatus());

        execute("USE OMM_Community;\nEXEC sp_rename 'stop_deviations', 'stop_deviations_gone'");
        try {
            // The application closes itself but the process may stay alive: the liveness probe is what restarts the pod
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (healthStatus() == 200 && System.nanoTime() < deadline) {
                Thread.sleep(500);
            }
            assertTrue("application is still healthy after a SQL error", healthStatus() != 200);
        } finally {
            execute("USE OMM_Community;\nEXEC sp_rename 'stop_deviations_gone', 'stop_deviations'");
        }
    }

    private int healthStatus() {
        try {
            HttpURLConnection connection = (HttpURLConnection) new URL("http://localhost:" + healthPort + "/health")
                    .openConnection();
            connection.setConnectTimeout(1000);
            connection.setReadTimeout(1000);
            return connection.getResponseCode();
        } catch (IOException e) {
            return -1;
        }
    }
}
