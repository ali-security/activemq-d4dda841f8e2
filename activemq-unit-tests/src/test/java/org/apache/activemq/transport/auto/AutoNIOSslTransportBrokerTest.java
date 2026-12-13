/**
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
package org.apache.activemq.transport.auto;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.net.URI;
import java.net.URISyntaxException;

import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import junit.framework.Test;
import junit.textui.TestRunner;

import org.apache.activemq.broker.TransportConnection;
import org.apache.activemq.broker.TransportConnector;
import org.apache.activemq.command.BrokerInfo;
import org.apache.activemq.command.WireFormatInfo;
import org.apache.activemq.openwire.OpenWireFormat;
import org.apache.activemq.openwire.OpenWireFormatFactory;
import org.apache.activemq.transport.TransportBrokerTestSupport;
import org.apache.activemq.util.Wait;

public class AutoNIOSslTransportBrokerTest extends TransportBrokerTestSupport {

    public static final String KEYSTORE_TYPE = "jks";
    public static final String PASSWORD = "password";
    public static final String SERVER_KEYSTORE = "src/test/resources/server.keystore";
    public static final String TRUST_KEYSTORE = "src/test/resources/client.keystore";

    @Override
    protected String getBindLocation() {
        return "auto+nio+ssl://localhost:0?transport.soWriteTimeout=20000";
    }

    @Override
    protected URI getBindURI() throws URISyntaxException {
        String uri = "auto+nio+ssl://localhost:0?soWriteTimeout=20000";
        uri = enabledProtocols != null ? uri + "&socket.enabledProtocols=" + enabledProtocols : uri;
        return new URI(uri);
    }

    @Override
    protected void setUp() throws Exception {
        System.setProperty("javax.net.ssl.trustStore", TRUST_KEYSTORE);
        System.setProperty("javax.net.ssl.trustStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.trustStoreType", KEYSTORE_TYPE);
        System.setProperty("javax.net.ssl.keyStore", SERVER_KEYSTORE);
        System.setProperty("javax.net.ssl.keyStorePassword", PASSWORD);
        System.setProperty("javax.net.ssl.keyStoreType", KEYSTORE_TYPE);

        maxWait = 10000;
        super.setUp();
    }

    public void testSslHandshakeRenegotiationTlsv12() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.2");
    }

    public void testSslHandshakeRenegotiationTlsv13() throws Exception {
        testSslHandshakeRenegotiation("TLSv1.3");
    }

    public void testSslHandshakeRenegotiationBeforeProtocolDetectionTlsv12() throws Exception {
        testSslHandshakeRenegotiationBeforeProtocolDetection("TLSv1.2");
    }

    public void testSslHandshakeRenegotiationBeforeProtocolDetectionTlsv13() throws Exception {
        testSslHandshakeRenegotiationBeforeProtocolDetection("TLSv1.3");
    }

    // Handshake updates (TLSv1.2 renegotiation or TLSv1.3 key updates) requested by
    // the client before it sent the bytes used to detect the protocol must be processed
    // by the auto transport, otherwise the protocol detection stalls and the connection
    // can't be established.
    protected void testSslHandshakeRenegotiationBeforeProtocolDetection(String protocol) throws Exception {
        final int port = connector.getServer().getConnectURI().getPort();
        final SSLSocket socket = (SSLSocket) SSLSocketFactory.getDefault().createSocket("localhost", port);
        try {
            socket.setSoTimeout(20000);
            socket.setEnabledProtocols(new String[] { protocol });
            socket.startHandshake();
            assertEquals(protocol, socket.getSession().getProtocol());

            // trigger a bunch of updates (either TLSv1.2 full updates or TLSv1.3 key updates)
            // before any application data has been sent
            for (int i = 0; i < 10; i++) {
                socket.startHandshake();
            }

            // give some time for the handshake updates
            Thread.sleep(500);

            // Send the OpenWire WireFormatInfo used to detect the protocol
            OpenWireFormat wireFormat = (OpenWireFormat) new OpenWireFormatFactory().createWireFormat();
            DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            wireFormat.marshal(wireFormat.getPreferedWireFormatInfo(), out);
            out.flush();

            // The broker must detect the protocol and answer with its own WireFormatInfo
            // followed by its BrokerInfo
            DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            Object command = wireFormat.unmarshal(in);
            assertTrue("Expected WireFormatInfo but got: " + command, command instanceof WireFormatInfo);
            wireFormat.renegotiateWireFormat((WireFormatInfo) command);

            command = wireFormat.unmarshal(in);
            assertTrue("Expected BrokerInfo but got: " + command, command instanceof BrokerInfo);

            final TransportConnector brokerConnector = broker.getTransportConnectorByScheme(getBindURI().getScheme());
            assertTrue("Connection should be registered", Wait.waitFor(new Wait.Condition() {
                @Override
                public boolean isSatisified() throws Exception {
                    for (TransportConnection connection : brokerConnector.getConnections()) {
                        if (connection.getRemoteAddress().contains(Integer.toString(socket.getLocalPort()))) {
                            return true;
                        }
                    }
                    return false;
                }
            }, 10000, 10));

            // check status advances, the transport must not be stuck
            checkHandshakeStatusAdvances(socket);
        } finally {
            socket.close();
        }
    }

    public static Test suite() {
        return suite(AutoNIOSslTransportBrokerTest.class);
    }

    public static void main(String[] args) {
        TestRunner.run(suite());
    }

}
