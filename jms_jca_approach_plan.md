# Architectural Plan: Oracle SOA Suite JMS JCA Integration Pattern

This document provides the reference design and specifications for building a Queue-Based integration pattern in Oracle SOA Suite 12c using JMS JCA adapters. It outlines the structure of JCA adapters, how they wire to BPEL, WSDL schemas, correlation sets, and Java integration points.

---

## 1. High-Level JMS JCA Architecture

In Oracle SOA Suite, JMS operations are executed through the resource adapter framework (JCA). Instead of coding Java JMS APIs, the composite engine uses the `JmsAdapter` resource adapter (`DbAdapter`, `JmsAdapter`, `AqAdapter`, etc.) configured on the WebLogic Server.

```
┌────────────────────────────────────────────────────────────────────────────────────────┐
│                                Oracle SOA Composite Container                          │
│                                                                                        │
│   ┌──────────────────┐       ┌─────────────────┐       ┌───────────────────────────┐   │
│   │ Inbound Service  │       │ BPEL Process    │       │ Outbound Reference        │   │
│   │  (JMS Adapter)   ├──────►│ (Orchestrator)  ├──────►│   (JMS Partner Link)      │   │
│   │                  │       │                 │       │                           │   │
│   └────────┬─────────┘       └────────┬────────┘       └─────────────┬─────────────┘   │
└────────────┼──────────────────────────┼──────────────────────────────┼─────────────────┘
             │                          │                              │
     Consumes Message           Correlates response            Produces Request
             ▼                          ▼                              ▼
  ┌──────────────────────┐   ┌──────────────────────┐       ┌──────────────────────┐
  │  jms/LoanRequestQueue│   │ jms/CreditRespQueue  │       │  jms/CreditReqQueue  │
  └──────────────────────┘   └──────────────────────┘       └──────────────────────┘
             ▲                          ▲                              ▲
      Client Publishes          Service Responds               Service Consumes
```

---

## 2. Core Oracle SOA Suite Components

To implement this pattern, we configure the following file structures:

### A. Inbound JCA Adapter Binding (`ConsumeLoanRequest_jms.jca`)
Defines the connection factory, destination queue JNDI name, message activation specifications, and mapping properties.

```xml
<adapter-config name="ConsumeLoanRequest" adapter="jms" wsdlLocation="ConsumeLoanRequest.wsdl" xmlns="http://platform.integration.oracle/blocks/adapter/fw/metadata">
  <connection-factory UIConnectionName="LocalWebLogic" location="eis/wls/Queue" adapterRef=""/>
  <endpoint-activation portType="Consume_Message_ptt" operation="Consume_Message">
    <activation-spec className="oracle.tip.adapter.jms.inbound.JmsConsumeActivationSpec">
      <property name="DestinationName" value="jms/LoanRequestQueue"/>
      <property name="UseMessageListener" value="true"/>
      <property name="PayloadType" value="TextMessage"/>
    </activation-spec>
  </endpoint-activation>
</adapter-config>
```

### B. Outbound JCA Adapter Binding (`ProduceCreditCheck_jms.jca`)
Specifies the partner link endpoint details for writing message payloads to downstream queues.

```xml
<adapter-config name="ProduceCreditCheck" adapter="jms" wsdlLocation="ProduceCreditCheck.wsdl" xmlns="http://platform.integration.oracle/blocks/adapter/fw/metadata">
  <connection-factory UIConnectionName="LocalWebLogic" location="eis/wls/Queue" adapterRef=""/>
  <endpoint-interaction portType="Produce_Message_ptt" operation="Produce_Message">
    <interaction-spec className="oracle.tip.adapter.jms.outbound.JmsProduceInteractionSpec">
      <property name="DestinationName" value="jms/CreditRequestQueue"/>
      <property name="DeliveryMode" value="Persistent"/>
      <property name="PayloadType" value="TextMessage"/>
    </interaction-spec>
  </endpoint-interaction>
</adapter-config>
```

### C. The Composite Wiring (`composite.xml`)
Connects the service interfaces (JMS consume), the BPEL components, and the references (JMS produce).

```xml
<?xml version="1.0" encoding="UTF-8" ?>
<composite name="LoanQueueOrchestration" revision="1.0" label="2026-08-18" mode="active" state="on"
           xmlns="http://xmlns.oracle.com/sca/1.0" xmlns:ui="http://xmlns.oracle.com/soa/designer/">
  
  <!-- Inbound JMS Entry Point -->
  <service name="ConsumeLoanRequest" ui:wsdlLocation="ConsumeLoanRequest.wsdl">
    <interface.wsdl interface="http://xmlns.oracle.com/pcbpel/adapter/jms/ConsumeLoanRequest#wsdl.interface(Consume_Message_ptt)"/>
    <binding.jca config="ConsumeLoanRequest_jms.jca"/>
  </service>

  <!-- BPEL Orchestrator Component -->
  <component name="LoanQueueOrchestratorBpel">
    <implementation.bpel src="LoanQueueOrchestratorBpel.bpel"/>
    <componentType>
      <service name="ConsumeLoanRequest" ui:wsdlLocation="ConsumeLoanRequest.wsdl">
        <interface.wsdl interface="http://xmlns.oracle.com/pcbpel/adapter/jms/ConsumeLoanRequest#wsdl.interface(Consume_Message_ptt)"/>
      </service>
      <reference name="ProduceCreditCheck" ui:wsdlLocation="ProduceCreditCheck.wsdl">
        <interface.wsdl interface="http://xmlns.oracle.com/pcbpel/adapter/jms/ProduceCreditCheck#wsdl.interface(Produce_Message_ptt)"/>
      </reference>
      <reference name="ConsumeCreditResponse" ui:wsdlLocation="ConsumeCreditResponse.wsdl">
        <interface.wsdl interface="http://xmlns.oracle.com/pcbpel/adapter/jms/ConsumeCreditResponse#wsdl.interface(Consume_Message_ptt)"/>
      </reference>
    </componentType>
  </component>

  <!-- Outbound References -->
  <reference name="ProduceCreditCheck" ui:wsdlLocation="ProduceCreditCheck.wsdl">
    <interface.wsdl interface="http://xmlns.oracle.com/pcbpel/adapter/jms/ProduceCreditCheck#wsdl.interface(Produce_Message_ptt)"/>
    <binding.jca config="ProduceCreditCheck_jms.jca"/>
  </reference>
  
  <reference name="ConsumeCreditResponse" ui:wsdlLocation="ConsumeCreditResponse.wsdl">
    <interface.wsdl interface="http://xmlns.oracle.com/pcbpel/adapter/jms/ConsumeCreditResponse#wsdl.interface(Consume_Message_ptt)"/>
    <binding.jca config="ConsumeCreditResponse_jms.jca"/>
  </reference>

  <!-- Wirings -->
  <wire><source.uri>ConsumeLoanRequest</source.uri><target.uri>LoanQueueOrchestratorBpel/ConsumeLoanRequest</target.uri></wire>
  <wire><source.uri>LoanQueueOrchestratorBpel/ProduceCreditCheck</source.uri><target.uri>ProduceCreditCheck</target.uri></wire>
  <wire><source.uri>LoanQueueOrchestratorBpel/ConsumeCreditResponse</source.uri><target.uri>ConsumeCreditResponse</target.uri></wire>
</composite>
```

---

## 3. Asynchronous BPEL Orchestration & Correlation Sets

When using queues, the BPEL process must coordinate asynchronous request-reply cycles. For example, when invoking the Credit Check:
1. BPEL writes to the request queue (`jms/CreditRequestQueue`).
2. BPEL must pause and wait for a response in `jms/CreditResponseQueue`.
3. To ensure BPEL resumes the **same** process instance, it defines a **Correlation Set** based on a unique token (like the client application's `SSN` or a `TransactionID`).

### BPEL Correlation Schema Definition (Conceptual Snippet)
```xml
<!-- Define properties to correlate -->
<bpel:properties>
  <bpel:property name="transactionId" type="xsd:string"/>
</bpel:properties>

<!-- Map property to specific elements in WSDL messages -->
<bpel:propertyAlias propertyName="tns:transactionId" 
                    messageType="ns1:LoanRequestMessage" part="payload" 
                    query="/types:LoanRequest/types:transactionId"/>
                    
<bpel:propertyAlias propertyName="tns:transactionId" 
                    messageType="ns2:CreditResponseMessage" part="payload" 
                    query="/types:CreditResponse/types:transactionId"/>

<!-- In BPEL Process Workflow -->
<correlationSets>
  <correlationSet name="TransactionCorrelation" properties="tns:transactionId"/>
</correlationSets>

<!-- Initiating Correlation on Receive -->
<receive name="ReceiveLoan" partnerLink="ConsumeLoanRequest" 
         portType="ns1:Consume_Message_ptt" operation="Consume_Message" 
         variable="InputVar" createInstance="yes">
  <correlations>
    <correlation set="TransactionCorrelation" initiate="yes"/>
  </correlations>
</receive>

<!-- Publishing Downstream -->
<invoke name="InvokeCredit" partnerLink="ProduceCreditCheck" 
        portType="ns3:Produce_Message_ptt" operation="Produce_Message" 
        inputVariable="CreditReqVar"/>

<!-- Waiting for Response matching Correlation Set -->
<receive name="ReceiveCreditResponse" partnerLink="ConsumeCreditResponse" 
         portType="ns4:Consume_Message_ptt" operation="Consume_Message" 
         variable="CreditRespVar">
  <correlations>
    <correlation set="TransactionCorrelation" initiate="no"/>
  </correlations>
</receive>
```

---

## 4. Java Client and Service Integrations

When executing this flow, Java backend applications interact with WebLogic JMS Queues.

1. **Java Client**: Uses JNDI lookup for `ConnectionFactory` and the request queue (`jms/LoanRequestQueue`). It sets `JMSCorrelationID` on the message before sending and registers a message listener or block-receives from `jms/LoanResponseQueue` matching the correlation ID.
2. **Java Microservices**: Listen on request queues (e.g., `jms/CreditRequestQueue`), process the request, copy the inbound message's `JMSCorrelationID` onto the outbound message header, and publish responses back to response queues (e.g. `jms/CreditResponseQueue`).
