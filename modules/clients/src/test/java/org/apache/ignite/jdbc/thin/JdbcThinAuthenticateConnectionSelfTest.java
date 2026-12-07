/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.jdbc.thin;

import java.io.DataInputStream;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.concurrent.Callable;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.binary.BinariesFactoryImpl;
import org.apache.ignite.internal.binary.BinaryWriterEx;
import org.apache.ignite.internal.processors.odbc.ClientListenerNioListener;
import org.apache.ignite.internal.processors.odbc.ClientListenerProtocolVersion;
import org.apache.ignite.internal.processors.odbc.ClientListenerRequest;
import org.apache.ignite.internal.processors.odbc.jdbc.JdbcConnectionContext;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.Test;

import static org.apache.ignite.internal.processors.authentication.AuthenticationProcessorSelfTest.asRoot;
import static org.apache.ignite.internal.processors.authentication.IgniteAuthenticationProcessor.INCORRECT_USER_OR_PASS;
import static org.apache.ignite.internal.processors.odbc.jdbc.JdbcConnectionContext.VER_2_1_0;
import static org.apache.ignite.internal.processors.odbc.jdbc.JdbcConnectionContext.VER_2_1_5;
import static org.apache.ignite.internal.processors.odbc.jdbc.JdbcConnectionContext.VER_2_3_0;
import static org.apache.ignite.internal.processors.odbc.jdbc.JdbcConnectionContext.VER_2_4_0;
import static org.apache.ignite.internal.processors.odbc.jdbc.JdbcConnectionContext.VER_2_5_0;

/**
 * Tests for authentication through JDBC thin connection.
 */
@SuppressWarnings("ThrowableNotThrown")
public class JdbcThinAuthenticateConnectionSelfTest extends JdbcThinAbstractSelfTest {
    /** */
    private static final String URL = "jdbc:ignite:thin://127.0.0.1";

    /** Authentication credentials. */
    private static final String AUTH_USER = "another_user";

    /** Authentication credentials. */
    private static final String AUTH_PASS = "passwd";

    /** {@inheritDoc} */
    @Override protected IgniteConfiguration getConfiguration(String igniteInstanceName) throws Exception {
        IgniteConfiguration cfg = super.getConfiguration(igniteInstanceName);

        cfg.setAuthenticationEnabled(true);

        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration()
                .setPersistenceEnabled(true)
                .setMaxSize(DataStorageConfiguration.DFLT_DATA_REGION_INITIAL_SIZE)
            )
        );

        return cfg;
    }

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        super.beforeTest();

        recreateDefaultDb();

        startGrids(2);

        grid(0).cluster().state(ClusterState.ACTIVE);

        asRoot(grid(0), s -> s.createUser(AUTH_USER, AUTH_PASS.toCharArray()));
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();
    }

    /**
     * @throws Exception If failed.
     */
    @Test
    public void testConnection() throws Exception {
        checkConnection(URL, "ignite", "ignite");
        checkConnection(URL, AUTH_USER, AUTH_PASS);
        checkConnection(URL + "?user=ignite&password=ignite", null, null);
        checkConnection(URL + "?user=%s&password=%s".formatted(AUTH_USER, AUTH_PASS), null, null);
    }

    /**
     */
    @Test
    public void testInvalidUserPassword() {
        String err = INCORRECT_USER_OR_PASS.formatted("null");
        checkInvalidUserPassword(URL, null, null, err);

        err = "The user name or password is incorrect";
        checkInvalidUserPassword(URL, "ignite", null, err);
        checkInvalidUserPassword(URL, AUTH_USER, null, err);
        checkInvalidUserPassword(URL, "ignite", "", err);
        checkInvalidUserPassword(URL, "ignite", "password", err);
        checkInvalidUserPassword(URL, AUTH_USER, "ignite", err);
        checkInvalidUserPassword(URL, AUTH_USER, "password", err);
        checkInvalidUserPassword(URL, AUTH_USER, "password", err);
    }

    /**
     * Checks that the clients using the legacy protocol versions, which handshake carries no credentials,
     * are not able to bypass the authentication.
     *
     * @throws Exception If failed.
     */
    @Test
    public void testLegacyProtocolHandshakeRejected() throws Exception {
        checkLegacyHandshakeRejected(VER_2_1_0, true);
        checkLegacyHandshakeRejected(VER_2_1_5, true);
        checkLegacyHandshakeRejected(VER_2_3_0, true);
        checkLegacyHandshakeRejected(VER_2_4_0, true);

        checkLegacyHandshakeRejected(VER_2_5_0, false);
    }

    /**
     * @param ver Protocol version.
     * @param needToFail {@code true} if handshake error expected.
     *
     * @see JdbcConnectionContext#initializeFromHandshake
     * @throws Exception If failed.
     */
    private void checkLegacyHandshakeRejected(ClientListenerProtocolVersion ver, boolean needToFail) throws Exception {
        ByteOrder byteOrder = ByteOrder.LITTLE_ENDIAN;

        BinariesFactoryImpl factory = new BinariesFactoryImpl();
        try (BinaryWriterEx writer = factory.writer(grid(0).context().cacheObjects().binaryContext(), false)) {
            writer.writeInt(0); // Message size placeholder.
            writer.writeByte((byte)ClientListenerRequest.HANDSHAKE);
            writer.writeShort(ver.major());
            writer.writeShort(ver.minor());
            writer.writeShort(ver.maintenance());
            writer.writeByte(ClientListenerNioListener.JDBC_CLIENT);

            // Distributed joins, enforce join order, collocated, replicated only, auto close cursors.
            for (int i = 0; i < 5; i++)
                writer.writeByte(0);

            if (ver.compareTo(ClientListenerProtocolVersion.create(2, 1, 5)) >= 0)
                writer.writeByte(0); // Lazy.

            if (ver.compareTo(ClientListenerProtocolVersion.create(2, 3, 0)) >= 0)
                writer.writeByte(0); // Skip reducer on update.

            if (ver.compareTo(VER_2_5_0) >= 0) {
                writer.writeString(AUTH_USER);
                writer.writeString(AUTH_PASS);
            }

            // Length.
            writer.writeInt(0, writer.out().position() - Integer.BYTES);

            try (Socket sock = new Socket("127.0.0.1", ClientConnectorConfiguration.DFLT_PORT)) {
                sock.setSoTimeout(10_000);

                sock.getOutputStream().write(writer.out().arrayCopy());
                sock.getOutputStream().flush();

                DataInputStream in = new DataInputStream(sock.getInputStream());

                byte[] sizeBytes = new byte[Integer.BYTES];

                in.readFully(sizeBytes);

                byte[] resp = new byte[ByteBuffer.wrap(sizeBytes).order(byteOrder).getInt()];

                in.readFully(resp);

                assertEquals("Handshake must be rejected [ver=" + ver + ']', needToFail ? 0 : 1, resp[0]);

                if (needToFail) {
                    assertTrue("Unexpected handshake error [ver=" + ver + ']',
                        new String(resp, StandardCharsets.UTF_8).contains(INCORRECT_USER_OR_PASS.formatted("null")));
                }
            }
        }
    }

    /**
     * @throws SQLException On failed.
     */
    @Test
    public void testUserSqlOnAuthorized() throws SQLException {
        try (Connection conn = DriverManager.getConnection(URL, "ignite", "ignite")) {
            conn.createStatement().execute("CREATE USER test WITH PASSWORD 'test'");

            checkConnection(URL, "TEST", "test");

            conn.createStatement().execute("ALTER USER test WITH PASSWORD 'newpasswd'");

            checkConnection(URL, "TEST", "newpasswd");

            conn.createStatement().execute("DROP USER test");

            checkInvalidUserPassword(URL, "TEST", "newpasswd",
                "The user name or password is incorrect");
        }
    }

    /**
     * @throws SQLException On error.
     */
    @Test
    public void testUserSqlWithNotIgniteUser() throws SQLException {
        try (Connection conn = DriverManager.getConnection(URL, AUTH_USER, AUTH_PASS)) {
            String err = "User management operations are not allowed for user";

            checkUnauthorizedOperation(conn, "CREATE USER test WITH PASSWORD 'test'", err);
            checkUnauthorizedOperation(conn, "ALTER USER test WITH PASSWORD 'newpasswd'", err);
            checkUnauthorizedOperation(conn, "DROP USER test", err);
            checkUnauthorizedOperation(conn, "DROP USER \"%s\"".formatted(AUTH_USER), err);

            conn.createStatement().execute("ALTER USER \"%s\" WITH PASSWORD 'newpasswd'".formatted(AUTH_USER));

            checkConnection(URL, AUTH_USER, "newpasswd");
        }
    }

    /**
     * @throws SQLException On error.
     */
    @Test
    public void testQuotedUsername() throws SQLException {
        // Spaces
        checkUserPassword(" test", "    ");
        checkUserPassword(" test ", " test ");
        checkUserPassword("test ", " ");
        checkUserPassword(" ", " ");
        checkUserPassword("user", "&/:=?");
        checkUserPassword("user", "&");
        checkUserPassword("user", "/");
        checkUserPassword("user", ":");
        checkUserPassword("user", "=");
        checkUserPassword("user", "?");

        // Nationals "user / password" in Russian.
        checkUserPassword("\\u044E\\u0437\\u0435\\u0440", "\\u043F\\u0430\\u0440\\u043E\\u043B\\u044C");

        // Nationals "user / password" in Chinese.
        checkUserPassword("\\u7528\\u6236", "\\u5BC6\\u78BC");
    }

    /**
     * @param user User name.
     * @param passwd User's password.
     * @throws SQLException On error.
     */
    private void checkUserPassword(String user, String passwd) throws SQLException {
        try (Connection conn = DriverManager.getConnection(URL, "ignite", "ignite")) {
            conn.createStatement().execute(String.format("CREATE USER \"%s\" WITH PASSWORD '%s'", user, passwd));

            checkConnection(URL, user, passwd);
            checkConnection(URL + String.format("?user={%s}&password={%s}", user, passwd), null, null);

            conn.createStatement().execute(String.format("DROP USER \"%s\"", user));
        }
    }

    /**
     * @param url Connection URL.
     * @param user User name.
     * @param passwd User password.
     * @throws SQLException On failed.
     */
    private void checkConnection(String url, String user, String passwd) throws SQLException {
        try (Connection conn = DriverManager.getConnection(url, user, passwd)) {
            conn.createStatement().execute("SELECT 1");
        }
    }

    /**
     * @param url Connection URL.
     * @param user User name.
     * @param passwd User password.
     * @param err Error message pattern.
     */
    private void checkInvalidUserPassword(final String url, final String user, final String passwd, String err) {
        GridTestUtils.assertThrows(log, new Callable<Void>() {
            @Override public Void call() throws Exception {
                checkConnection(url, user, passwd);

                return null;
            }
        }, SQLException.class, err);
    }

    /**
     * @param conn JDBC connection.
     * @param sql SQL query.
     * @param err Error message pattern.
     */
    private void checkUnauthorizedOperation(final Connection conn, final String sql, String err) {
        GridTestUtils.assertThrows(log, new Callable<Void>() {
            @Override public Void call() throws Exception {
                conn.createStatement().execute(sql);

                return null;
            }
        }, SQLException.class, err);
    }
}
