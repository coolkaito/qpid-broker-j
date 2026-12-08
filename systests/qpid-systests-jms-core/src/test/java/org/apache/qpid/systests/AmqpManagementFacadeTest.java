/*
 *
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
 *
 */
package org.apache.qpid.systests;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import javax.jms.JMSException;
import javax.jms.MapMessage;
import javax.jms.MessageProducer;
import javax.jms.Queue;
import javax.jms.Session;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.qpid.server.model.Protocol;
import org.apache.qpid.test.utils.QpidUnitTestExtension;

@ExtendWith(QpidUnitTestExtension.class)
class AmqpManagementFacadeTest
{
    private final AmqpManagementFacade _facade = new AmqpManagementFacade(Protocol.AMQP_1_0);
    private final Session _session = mock();
    private final MessageProducer _producer = mock();
    private final MapMessage _message = mock();

    @BeforeEach
    void setUp() throws Exception
    {
        final Queue management = mock();
        when(_session.createQueue("$management")).thenReturn(management);
        when(_session.createProducer(management)).thenReturn(_producer);
        when(_session.createMapMessage()).thenReturn(_message);
    }

    @ParameterizedTest
    @ValueSource(strings = {"send", "commit"})
    void testDeletePreservesOperationFailureWhenProducerCloseFails(final String operation) throws Exception
    {
        final JMSException primary = new JMSException(operation + " failed");
        final JMSException cleanup = new JMSException("close failed");
        if ("commit".equals(operation))
        {
            when(_session.getTransacted()).thenReturn(true);
            doThrow(primary).when(_session).commit();
        }
        else
        {
            doThrow(primary).when(_producer).send(_message);
        }
        doThrow(cleanup).when(_producer).close();

        assertSame(primary, assertThrows(JMSException.class,
                () -> _facade.deleteEntityUsingAmqpManagement("node", _session, "org.apache.qpid.VirtualHostNode")));
        assertEquals(1, primary.getSuppressed().length);
        assertSame(cleanup, primary.getSuppressed()[0]);
        verify(_producer).close();
    }

    @Test
    void testDeleteClosesProducerAfterOperationFailure() throws Exception
    {
        final JMSException primary = new JMSException("send failed");
        doThrow(primary).when(_producer).send(_message);

        assertSame(primary, assertThrows(JMSException.class,
                () -> _facade.deleteEntityUsingAmqpManagement("node", _session, "org.apache.qpid.VirtualHostNode")));
        assertEquals(0, primary.getSuppressed().length);
        verify(_producer).close();
    }

    @Test
    void testDeletePreservesErrorWhenProducerCloseFails() throws Exception
    {
        final Error primary = new AssertionError("send failed");
        final JMSException cleanup = new JMSException("close failed");
        doThrow(primary).when(_producer).send(_message);
        doThrow(cleanup).when(_producer).close();

        assertSame(primary, assertThrows(AssertionError.class,
                () -> _facade.deleteEntityUsingAmqpManagement("node", _session, "org.apache.qpid.VirtualHostNode")));
        assertEquals(1, primary.getSuppressed().length);
        assertSame(cleanup, primary.getSuppressed()[0]);
    }

    @Test
    void testDeleteReportsProducerCloseFailureAfterSuccessfulOperation() throws Exception
    {
        final JMSException cleanup = new JMSException("close failed");
        doThrow(cleanup).when(_producer).close();

        assertSame(cleanup, assertThrows(JMSException.class,
                () -> _facade.deleteEntityUsingAmqpManagement("node", _session, "org.apache.qpid.VirtualHostNode")));
        verify(_producer).send(_message);
    }

    @Test
    void testDeleteDoesNotSuppressFailureOntoItself() throws Exception
    {
        final JMSException primary = new JMSException("send and close failed");
        doThrow(primary).when(_producer).send(_message);
        doThrow(primary).when(_producer).close();

        assertSame(primary, assertThrows(JMSException.class,
                () -> _facade.deleteEntityUsingAmqpManagement("node", _session, "org.apache.qpid.VirtualHostNode")));
        assertEquals(0, primary.getSuppressed().length);
    }

    @Test
    void testDeleteClosesProducerAfterSuccessfulOperation() throws Exception
    {
        _facade.deleteEntityUsingAmqpManagement("node", _session, "org.apache.qpid.VirtualHostNode");

        verify(_producer).send(_message);
        verify(_producer).close();
    }
}
