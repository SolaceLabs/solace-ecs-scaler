package com.solace.scalers.aws_ecs.model;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;

public class ScalerConfigParserTest {

    @Test
    public void testParse_valid() throws Exception {
        String configFile = "src/test/resources/configs/valid-config.yaml";

        ScalerConfig scalerConfig = ScalerConfigParser.validateScalerConfig(ScalerConfigParser.parseScalerConfig(configFile));

        assertEquals(scalerConfig.brokerConfig.msgVpnName, "testVpn");
        assertEquals(scalerConfig.brokerConfig.activeMsgVpnSempConfig.brokerSempUrl, "http://my.solace.broker.com:943");
        assertEquals(scalerConfig.brokerConfig.standbyMsgVpnSempConfig.brokerSempUrl, "http://standby.solace.broker.com:943");
        assertEquals(scalerConfig.ecsServiceConfig.size(), 3);
        assertEquals(scalerConfig.ecsServiceConfig.get(0).ecsCluster, "ecsCluster1");
        assertEquals(scalerConfig.ecsServiceConfig.get(0).ecsService, "ecsService1");
    }

    @Test
    public void testParse_incompleteBrokerConfig() throws Exception {
        String configFile = "src/test/resources/configs/invalid-broker-config.yaml";

        ScalerConfig parsedConfig = ScalerConfigParser.parseScalerConfig(configFile);
        assertNotNull(parsedConfig.brokerConfig.activeMsgVpnSempConfig);
        assertNull(parsedConfig.brokerConfig.msgVpnName);

        NullPointerException exception = assertThrows(NullPointerException.class,
                () -> ScalerConfigParser.validateScalerConfig(parsedConfig));
        assertEquals("MsgVpnName is required", exception.getMessage());
    }

    @Test
    public void testParse_duplicateECSServiceConfig() throws Exception {
        String configFile = "src/test/resources/configs/duplicate-ecs-service-config.yaml";

        ScalerConfig parsedConfig = ScalerConfigParser.parseScalerConfig(configFile);
        assertEquals(3, parsedConfig.ecsServiceConfig.size());
        assertEquals(parsedConfig.ecsServiceConfig.get(0).ecsCluster, parsedConfig.ecsServiceConfig.get(1).ecsCluster);
        assertEquals(parsedConfig.ecsServiceConfig.get(0).ecsService, parsedConfig.ecsServiceConfig.get(1).ecsService);

        Exception exception = assertThrows(Exception.class,
                () -> ScalerConfigParser.validateScalerConfig(parsedConfig));
        assertEquals("There were 1 validation errors detected in the configuration", exception.getMessage());
    }

    @Test
    public void testParse_duplicateQueueNameConfig() throws Exception {
        String configFile = "src/test/resources/configs/duplicate-queue-name-config.yaml";

        ScalerConfig parsedConfig = ScalerConfigParser.parseScalerConfig(configFile);
        assertEquals(3, parsedConfig.ecsServiceConfig.size());
        assertEquals("service-queue-1", parsedConfig.ecsServiceConfig.get(0).queueName);
        assertEquals("service-queue-1", parsedConfig.ecsServiceConfig.get(1).queueName);

        Exception exception = assertThrows(Exception.class,
                () -> ScalerConfigParser.validateScalerConfig(parsedConfig));
        assertEquals("There were 1 validation errors detected in the configuration", exception.getMessage());
    }
}
