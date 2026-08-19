# End-to-End Call Chain: Oracle SOA JMS JCA Integration Pattern

This document traces the complete application flow from configuration files → Java files → JMS Queues → Java files → configuration files, providing line-level references for every step in the chain.

---

## 1. Complete File Inventory

### Configuration Files (soa-composite/)

| File | Role | Key JNDI / Queue Reference |
|------|------|----------------------------|
| `composite.xml` | Master wiring schema | Binds services, component, references, wires |
| `LoanSchemas.xsd` | XML schema types | `LoanRequest`, `CreditRequest`, `CreditResponse`, `LoanResponse` |
| `ConsumeLoanRequest_jms.jca` | Inbound JCA Adapter | `jms/LoanRequestQueue` |
| `ConsumeLoanRequest.wsdl` | WSDL interface | `Consume_Message_ptt` / `Consume_Message_msg` |
| `ProduceCreditCheck_jms.jca` | Outbound JCA Adapter | `jms/CreditRequestQueue` |
| `ProduceCreditCheck.wsdl` | WSDL interface | `Produce_Message_ptt` / `Produce_Message_msg` |
| `ConsumeCreditResponse_jms.jca` | Inbound JCA Adapter | `jms/CreditResponseQueue` |
| `ConsumeCreditResponse.wsdl` | WSDL interface | `Consume_Message_ptt` / `Consume_Message_msg` |
| `ProduceLoanResponse_jms.jca` | Outbound JCA Adapter | `jms/LoanResponseQueue` |
| `ProduceLoanResponse.wsdl` | WSDL interface | `Produce_Message_ptt` / `Produce_Message_msg` |
| `LoanQueueOrchestratorBpel.bpel` | WS-BPEL 2.0 Process | Orchestration sequence with correlation sets |
| `LoanQueueOrchestratorBpel.componentType` | Component contract | Service/Reference interface declarations |

### Java Files (src/main/java/com/freddiemac/jms/)

| File | Role | Key Queue Reference |
|------|------|---------------------|
| `util/JndiHelper.java` | JNDI context factory | `eis/wls/Queue` (ConnectionFactory) |
| `client/LoanApprovalClient.java` | Client producer/consumer | `jms/LoanRequestQueue`, `jms/LoanResponseQueue` |
| `service/LoanOrchestratorListener.java` | Inbound JCA sim listener | `jms/LoanRequestQueue`, `jms/LoanResponseQueue` |
| `bpel/LoanQueueOrchestratorBpel.java` | BPEL engine simulator | `jms/CreditRequestQueue`, `jms/CreditResponseQueue` |
| `service/CreditServiceListener.java` | Credit microservice | `jms/CreditRequestQueue`, `jms/CreditResponseQueue` |

---

## 2. Configuration-to-Java Mapping

This section shows how every SOA composite configuration element maps to a Java implementation.

### A. Composite Service → Java Listener

```
composite.xml (Line 24-27)                     LoanOrchestratorListener.java
┌─────────────────────────────────┐            ┌──────────────────────────────────────────┐
│ <service name="ConsumeLoanReq"> │            │ main() {                                 │
│   <binding.jca config=          │ ─────────► │   consumer = session.createConsumer(      │
│     "ConsumeLoanRequest_jms.jca"│            │     jndiContext.lookup(                   │
│   />                            │            │       "jms/LoanRequestQueue"));  // L48   │
│ </service>                      │            │ }                                        │
└─────────────┬───────────────────┘            └──────────────────────────────────────────┘
              │
              ▼
ConsumeLoanRequest_jms.jca (Line 5)
┌─────────────────────────────────┐
│ DestinationName =               │
│   "jms/LoanRequestQueue"       │
│ PayloadType = "TextMessage"    │
└─────────────────────────────────┘
```

### B. Composite Component → Java BPEL Engine

```
composite.xml (Line 30-46)                     LoanOrchestratorListener.java (L71, L89)
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <component name=                  │          │ LoanQueueOrchestratorBpel bpelEngine =   │
│   "LoanQueueOrchestratorBpel">    │          │   new LoanQueueOrchestratorBpel(); //L71 │
│   <implementation.bpel            │ ───────► │                                          │
│     src="...Bpel.bpel"/>          │          │ bpelEngine.orchestrate(                  │
│ </component>                      │          │   requestXml, correlationId);     //L89  │
└───────────────────────────────────┘          └──────────────────────────────────────────┘
         │
         ▼ references
LoanQueueOrchestratorBpel.bpel                 LoanQueueOrchestratorBpel.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <invoke name="InvokeCreditCheck"  │          │ producer = session.createProducer(       │
│  partnerLink="ProduceCreditCheck" │ ───────► │   jndiContext.lookup(                    │
│  operation="Produce_Message"/>    │          │     "jms/CreditRequestQueue"));  //L61   │
│                        (L87-89)   │          │ producer.send(requestMsg);       //L76   │
└───────────────────────────────────┘          └──────────────────────────────────────────┘
```

### C. Composite Reference → Java JMS Producer/Consumer

```
composite.xml (Line 49-52)                     LoanQueueOrchestratorBpel.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <reference name="ProduceCreditChk"│          │ CREDIT_REQUEST_QUEUE =                   │
│   <binding.jca config=            │ ───────► │   "jms/CreditRequestQueue"       //L21   │
│     "ProduceCreditCheck_jms.jca"/>│          │ producer.send(requestMsg);       //L76   │
│ </reference>                      │          └──────────────────────────────────────────┘
└───────────────────────────────────┘

composite.xml (Line 55-58)                     LoanQueueOrchestratorBpel.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <reference name="ConsumeCreditRes"│          │ CREDIT_RESPONSE_QUEUE =                  │
│   <binding.jca config=            │ ───────► │   "jms/CreditResponseQueue"      //L22   │
│     "ConsumeCreditResponse_jms.jca│          │ consumer = session.createConsumer(       │
│   />                              │          │   responseQueue, selector);      //L81   │
│ </reference>                      │          └──────────────────────────────────────────┘
└───────────────────────────────────┘

composite.xml (Line 61-64)                     LoanOrchestratorListener.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <reference name="ProduceLoanResp" │          │ RESPONSE_QUEUE_JNDI =                    │
│   <binding.jca config=            │ ───────► │   "jms/LoanResponseQueue"        //L25   │
│     "ProduceLoanResponse_jms.jca" │          │ producer.send(replyDestination,          │
│   />                              │          │   replyMessage);                 //L102  │
│ </reference>                      │          └──────────────────────────────────────────┘
└───────────────────────────────────┘
```

### D. BPEL Correlation Set → Java JMS Selector

```
LoanQueueOrchestratorBpel.bpel                 LoanQueueOrchestratorBpel.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <correlationSet                   │          │ String selector =                        │
│   name="TransactionCorrelation"   │ ───────► │   "JMSCorrelationID = '"                │
│   properties="transactionId"/>    │          │     + correlationId + "'";       //L79   │
│                          (L52-54) │          │ consumer = session.createConsumer(       │
│                                   │          │   responseQueue, selector);      //L81   │
│ <receive name="ReceiveCreditResp" │          └──────────────────────────────────────────┘
│   <correlation set="Transaction   │
│     Correlation" initiate="no"/>  │
│                          (L92-98) │
└───────────────────────────────────┘
```

### E. XSD Schema → Java XML Builders

```
LoanSchemas.xsd                                LoanApprovalClient.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <element name="LoanRequest">      │          │ buildLoanRequestXml() {          //L115  │
│   <sequence>                      │ ───────► │   <types:transactionId>                  │
│     <element name="transactionId">│          │   <types:ssn>                            │
│     <element name="ssn">          │          │   <types:applicantName>                  │
│     <element name="applicantName">│          │   <types:requestedAmount>                │
│     <element name="requestedAmt"> │          │   <types:monthlyIncome>                  │
│     <element name="monthlyIncome">│          │ }                                        │
│   </sequence>                     │          └──────────────────────────────────────────┘
└───────────────────────────────────┘

LoanSchemas.xsd                                LoanQueueOrchestratorBpel.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <element name="CreditRequest">    │ ───────► │ buildCreditRequestXml()          //L136  │
│ <element name="CreditResponse">   │ ───────► │ extractElementValue("creditScore") //L90 │
│ <element name="LoanResponse">     │ ───────► │ buildLoanResponseXml()           //L144  │
└───────────────────────────────────┘          └──────────────────────────────────────────┘

LoanSchemas.xsd                                CreditServiceListener.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <element name="CreditResponse">   │ ───────► │ buildCreditResponseXml()         //L164  │
└───────────────────────────────────┘          └──────────────────────────────────────────┘
```

### F. WSDL PartnerLinkTypes → Java JNDI Queue Lookups

```
ConsumeLoanRequest.wsdl                        LoanOrchestratorListener.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <plt:partnerLinkType              │          │ Queue requestQueue = (Queue)             │
│   name="Consume_Message_plt">     │ ───────► │   jndiContext.lookup(                    │
│   <plt:role name=                 │          │     "jms/LoanRequestQueue");     //L48   │
│     "Consume_Message_role"/>      │          └──────────────────────────────────────────┘
└───────────────────────────────────┘

ProduceCreditCheck.wsdl                        LoanQueueOrchestratorBpel.java
┌───────────────────────────────────┐          ┌──────────────────────────────────────────┐
│ <plt:partnerLinkType              │          │ Queue requestQueue = (Queue)             │
│   name="Produce_Message_plt">     │ ───────► │   jndiContext.lookup(                    │
│   <plt:role name=                 │          │     "jms/CreditRequestQueue");   //L61   │
│     "Produce_Message_role"/>      │          └──────────────────────────────────────────┘
└───────────────────────────────────┘
```

---

## 3. End-to-End Sequential Call Chain

This is the complete step-by-step execution trace showing every method call, queue interaction, and file touched.

### Step 1: Client Publishes Loan Request

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 1.1 | Entry point | `LoanApprovalClient.java` | L25 | `main(String[] args)` |
| 1.2 | Create JNDI Context | `JndiHelper.java` | L25 | `getInitialContext()` → sets `WLInitialContextFactory`, `t3://localhost:7001` |
| 1.3 | Lookup ConnectionFactory | `JndiHelper.java` | L59 | `getConnectionFactoryJndi()` → returns `"eis/wls/Queue"` |
| 1.4 | JNDI lookup CF | `LoanApprovalClient.java` | L47 | `jndiContext.lookup("eis/wls/Queue")` |
| 1.5 | Lookup Request Queue | `LoanApprovalClient.java` | L51 | `jndiContext.lookup("jms/LoanRequestQueue")` |
| 1.6 | Lookup Response Queue | `LoanApprovalClient.java` | L54 | `jndiContext.lookup("jms/LoanResponseQueue")` |
| 1.7 | Generate Correlation ID | `LoanApprovalClient.java` | L64 | `"TX-" + UUID.randomUUID()` → e.g. `"TX-A1B2C3D4"` |
| 1.8 | Build LoanRequest XML | `LoanApprovalClient.java` | L65 | `buildLoanRequestXml()` → schema: `LoanSchemas.xsd:LoanRequest` |
| 1.9 | Set JMSCorrelationID | `LoanApprovalClient.java` | L73 | `requestMessage.setJMSCorrelationID("TX-A1B2C3D4")` |
| 1.10 | Set JMSReplyTo | `LoanApprovalClient.java` | L74 | `requestMessage.setJMSReplyTo(responseQueue)` → `jms/LoanResponseQueue` |
| 1.11 | **SEND** to queue | `LoanApprovalClient.java` | L76 | `producer.send(requestMessage)` → **jms/LoanRequestQueue** |
| 1.12 | Create selector consumer | `LoanApprovalClient.java` | L82 | `session.createConsumer(responseQueue, "JMSCorrelationID='TX-A1B2C3D4'")` |
| 1.13 | Block-wait for response | `LoanApprovalClient.java` | L85 | `consumer.receive(30000)` → **waiting on jms/LoanResponseQueue** |

**Config file backing this step:**
- Queue: `ConsumeLoanRequest_jms.jca` → `DestinationName = jms/LoanRequestQueue`
- WSDL: `ConsumeLoanRequest.wsdl` → message `Consume_Message_msg` carries `LoanRequest` element
- Schema: `LoanSchemas.xsd` → `<element name="LoanRequest">` defines payload structure

---

### Step 2: Orchestrator Listener Receives Request

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 2.1 | Entry point | `LoanOrchestratorListener.java` | L28 | `main(String[] args)` |
| 2.2 | Create JNDI Context | `JndiHelper.java` | L25 | `getInitialContext()` |
| 2.3 | Lookup Request Queue | `LoanOrchestratorListener.java` | L48 | `jndiContext.lookup("jms/LoanRequestQueue")` |
| 2.4 | Lookup Response Queue | `LoanOrchestratorListener.java` | L51 | `jndiContext.lookup("jms/LoanResponseQueue")` |
| 2.5 | Start consumer polling | `LoanOrchestratorListener.java` | L74 | `consumer.receive(1000)` in `while(running)` loop |
| 2.6 | **RECEIVE** from queue | `LoanOrchestratorListener.java` | L75 | Message arrives from **jms/LoanRequestQueue** |
| 2.7 | Extract correlation ID | `LoanOrchestratorListener.java` | L83 | `textMessage.getJMSCorrelationID()` → `"TX-A1B2C3D4"` |
| 2.8 | Extract XML payload | `LoanOrchestratorListener.java` | L82 | `textMessage.getText()` → LoanRequest XML |
| 2.9 | Instantiate BPEL engine | `LoanOrchestratorListener.java` | L71 | `new LoanQueueOrchestratorBpel()` |
| 2.10 | **DELEGATE** to BPEL | `LoanOrchestratorListener.java` | L89 | `bpelEngine.orchestrate(requestXml, correlationId)` |

**Config file backing this step:**
- Wiring: `composite.xml` L67-70 → `<wire>` links `ConsumeLoanRequest` service → `LoanQueueOrchestratorBpel/ConsumeLoanRequest`
- JCA: `ConsumeLoanRequest_jms.jca` → activation spec class `JmsConsumeActivationSpec`
- BPEL: `LoanQueueOrchestratorBpel.bpel` L62-68 → `<receive name="ReceiveLoanRequest" createInstance="yes">`

---

### Step 3: BPEL Engine Invokes Credit Check Service

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 3.1 | Enter orchestration | `LoanQueueOrchestratorBpel.java` | L33 | `orchestrate(loanRequestXml, correlationId)` |
| 3.2 | Parse LoanRequest XML | `LoanQueueOrchestratorBpel.java` | L37-42 | `extractElementValue()` → ssn, applicantName, requestedAmount, monthlyIncome |
| 3.3 | Build CreditRequest XML | `LoanQueueOrchestratorBpel.java` | L47 | `buildCreditRequestXml()` → schema: `LoanSchemas.xsd:CreditRequest` |
| 3.4 | Create JNDI Context | `JndiHelper.java` | L25 | `getInitialContext()` |
| 3.5 | Lookup Credit Req Queue | `LoanQueueOrchestratorBpel.java` | L61 | `jndiContext.lookup("jms/CreditRequestQueue")` |
| 3.6 | Lookup Credit Resp Queue | `LoanQueueOrchestratorBpel.java` | L62 | `jndiContext.lookup("jms/CreditResponseQueue")` |
| 3.7 | Set JMSCorrelationID | `LoanQueueOrchestratorBpel.java` | L74 | `requestMsg.setJMSCorrelationID("TX-A1B2C3D4")` |
| 3.8 | Set JMSReplyTo | `LoanQueueOrchestratorBpel.java` | L75 | `requestMsg.setJMSReplyTo(responseQueue)` → `jms/CreditResponseQueue` |
| 3.9 | **SEND** to queue | `LoanQueueOrchestratorBpel.java` | L76 | `producer.send(requestMsg)` → **jms/CreditRequestQueue** |
| 3.10 | Build correlation selector | `LoanQueueOrchestratorBpel.java` | L79 | `"JMSCorrelationID = 'TX-A1B2C3D4'"` |
| 3.11 | Create selective consumer | `LoanQueueOrchestratorBpel.java` | L81 | `session.createConsumer(responseQueue, selector)` |
| 3.12 | Block-wait for response | `LoanQueueOrchestratorBpel.java` | L84 | `consumer.receive(15000)` → **waiting on jms/CreditResponseQueue** |

**Config file backing this step:**
- BPEL: `LoanQueueOrchestratorBpel.bpel` L70-84 → `<assign name="AssignCreditRequest">` copies fields
- BPEL: `LoanQueueOrchestratorBpel.bpel` L87-89 → `<invoke name="InvokeCreditCheck" partnerLink="ProduceCreditCheck">`
- Wiring: `composite.xml` L71-74 → `<wire>` links `LoanQueueOrchestratorBpel/ProduceCreditCheck` → `ProduceCreditCheck`
- JCA: `ProduceCreditCheck_jms.jca` → `DestinationName = jms/CreditRequestQueue`, `DeliveryMode = Persistent`
- WSDL: `ProduceCreditCheck.wsdl` → message carries `CreditRequest` element
- BPEL: `LoanQueueOrchestratorBpel.bpel` L92-98 → `<receive name="ReceiveCreditResponse">` with `<correlation set="TransactionCorrelation" initiate="no"/>`
- Wiring: `composite.xml` L75-78 → `<wire>` links `LoanQueueOrchestratorBpel/ConsumeCreditResponse` → `ConsumeCreditResponse`
- JCA: `ConsumeCreditResponse_jms.jca` → `DestinationName = jms/CreditResponseQueue`

---

### Step 4: Credit Service Processes Request

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 4.1 | Entry point | `CreditServiceListener.java` | L28 | `main(String[] args)` |
| 4.2 | Create JNDI Context | `JndiHelper.java` | L25 | `getInitialContext()` |
| 4.3 | Lookup Credit Req Queue | `CreditServiceListener.java` | L48 | `jndiContext.lookup("jms/CreditRequestQueue")` |
| 4.4 | Lookup Credit Resp Queue | `CreditServiceListener.java` | L51 | `jndiContext.lookup("jms/CreditResponseQueue")` |
| 4.5 | Start consumer polling | `CreditServiceListener.java` | L73 | `consumer.receive(1000)` in `while(running)` loop |
| 4.6 | **RECEIVE** from queue | `CreditServiceListener.java` | L74 | Message arrives from **jms/CreditRequestQueue** |
| 4.7 | Extract correlation ID | `CreditServiceListener.java` | L82 | `textMessage.getJMSCorrelationID()` → `"TX-A1B2C3D4"` |
| 4.8 | Extract XML payload | `CreditServiceListener.java` | L81 | `textMessage.getText()` → CreditRequest XML |
| 4.9 | Parse SSN | `CreditServiceListener.java` | L88 | `extractElementValue(requestXml, "ssn")` |
| 4.10 | **Business Logic** | `CreditServiceListener.java` | L92-97 | SSN starts with `"999"` → score=450, risk="POOR"; else → score=720, risk="GOOD" |
| 4.11 | Build CreditResponse XML | `CreditServiceListener.java` | L100 | `buildCreditResponseXml()` → schema: `LoanSchemas.xsd:CreditResponse` |
| 4.12 | Resolve reply destination | `CreditServiceListener.java` | L103-106 | `textMessage.getJMSReplyTo()` or fallback to `jms/CreditResponseQueue` |
| 4.13 | Set JMSCorrelationID | `CreditServiceListener.java` | L112 | `replyMessage.setJMSCorrelationID("TX-A1B2C3D4")` ← **preserves original ID** |
| 4.14 | **SEND** to queue | `CreditServiceListener.java` | L113 | `producer.send(replyDestination, replyMessage)` → **jms/CreditResponseQueue** |

**Config file backing this step:**
- Schema: `LoanSchemas.xsd` → `<element name="CreditResponse">` with `transactionId`, `creditScore`, `riskRating`

---

### Step 5: BPEL Engine Receives Credit Response & Builds Final Response

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 5.1 | Correlation match | `LoanQueueOrchestratorBpel.java` | L84 | `consumer.receive(15000)` unblocks → message with `JMSCorrelationID = "TX-A1B2C3D4"` |
| 5.2 | Extract response XML | `LoanQueueOrchestratorBpel.java` | L87 | `responseMsg.getText()` → CreditResponse XML |
| 5.3 | Parse credit score | `LoanQueueOrchestratorBpel.java` | L90-92 | `extractElementValue("creditScore")` → 720, `extractElementValue("riskRating")` → "GOOD" |
| 5.4 | **Decision logic** | `LoanQueueOrchestratorBpel.java` | L100-107 | `if (score >= 500)` → APPROVED, rate=4.5%, limit=requestedAmount; else → DENIED |
| 5.5 | Build LoanResponse XML | `LoanQueueOrchestratorBpel.java` | L109 | `buildLoanResponseXml()` → schema: `LoanSchemas.xsd:LoanResponse` |
| 5.6 | **RETURN** to caller | `LoanQueueOrchestratorBpel.java` | L109 | Returns LoanResponse XML string to `LoanOrchestratorListener` |

**Config file backing this step:**
- BPEL: `LoanQueueOrchestratorBpel.bpel` L92-98 → `<receive name="ReceiveCreditResponse">` with correlation
- BPEL: `LoanQueueOrchestratorBpel.bpel` L101-128 → `<assign name="AssignLoanResponse">` copies and sets fields
- BPEL: `LoanQueueOrchestratorBpel.bpel` L131-133 → `<invoke name="ReplyToClient" partnerLink="ProduceLoanResponse">`

---

### Step 6: Orchestrator Listener Publishes Final Response

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 6.1 | Receive BPEL result | `LoanOrchestratorListener.java` | L89 | `responseXml = bpelEngine.orchestrate(...)` returns |
| 6.2 | Resolve reply destination | `LoanOrchestratorListener.java` | L92-95 | `textMessage.getJMSReplyTo()` or fallback `jms/LoanResponseQueue` |
| 6.3 | Create reply message | `LoanOrchestratorListener.java` | L100 | `session.createTextMessage(responseXml)` |
| 6.4 | Set JMSCorrelationID | `LoanOrchestratorListener.java` | L101 | `replyMessage.setJMSCorrelationID("TX-A1B2C3D4")` |
| 6.5 | **SEND** to queue | `LoanOrchestratorListener.java` | L102 | `producer.send(replyDestination, replyMessage)` → **jms/LoanResponseQueue** |

**Config file backing this step:**
- Wiring: `composite.xml` L79-82 → `<wire>` links `LoanQueueOrchestratorBpel/ProduceLoanResponse` → `ProduceLoanResponse`
- JCA: `ProduceLoanResponse_jms.jca` → `DestinationName = jms/LoanResponseQueue`
- WSDL: `ProduceLoanResponse.wsdl` → message carries `LoanResponse` element

---

### Step 7: Client Receives Final Response

| # | Action | File | Line | Detail |
|---|--------|------|------|--------|
| 7.1 | Selector match | `LoanApprovalClient.java` | L85 | `consumer.receive(30000)` unblocks → message with `JMSCorrelationID = "TX-A1B2C3D4"` |
| 7.2 | Extract response XML | `LoanApprovalClient.java` | L88 | `responseMessage.getText()` → LoanResponse XML |
| 7.3 | Verify correlation | `LoanApprovalClient.java` | L90 | `responseMessage.getJMSCorrelationID()` → confirms `"TX-A1B2C3D4"` |
| 7.4 | Print result | `LoanApprovalClient.java` | L89-90 | Displays full LoanResponse XML and confirmed correlation ID |
| 7.5 | Cleanup | `LoanApprovalClient.java` | L98-112 | Closes producer, consumer, session, connection, jndiContext |

---

## 4. Complete Message Flow Sequence Diagram

```mermaid
sequenceDiagram
    autonumber

    actor Client as LoanApprovalClient.java
    participant LRQ as jms/LoanRequestQueue
    participant Listener as LoanOrchestratorListener.java
    participant BPEL as LoanQueueOrchestratorBpel.java
    participant CRQ as jms/CreditRequestQueue
    participant Credit as CreditServiceListener.java
    participant CRESP as jms/CreditResponseQueue
    participant LRESP as jms/LoanResponseQueue

    Note over Client: main() L25<br/>JndiHelper.getInitialContext() L42<br/>lookup("eis/wls/Queue") L47<br/>lookup("jms/LoanRequestQueue") L51<br/>UUID → "TX-A1B2C3D4" L64<br/>buildLoanRequestXml() L65

    Client->>LRQ: producer.send(requestMessage) L76<br/>JMSCorrelationID="TX-A1B2C3D4"<br/>JMSReplyTo=jms/LoanResponseQueue

    Note over Client: consumer.receive(30000) L85<br/>selector: JMSCorrelationID='TX-A1B2C3D4'<br/>BLOCKING on jms/LoanResponseQueue

    LRQ->>Listener: consumer.receive(1000) L75<br/>Message arrives

    Note over Listener: getJMSCorrelationID() L83<br/>getText() → LoanRequest XML L82

    Listener->>BPEL: bpelEngine.orchestrate(requestXml, correlationId) L89

    Note over BPEL: extractElementValue(ssn,name,amount) L37-42<br/>buildCreditRequestXml() L47

    BPEL->>CRQ: producer.send(requestMsg) L76<br/>JMSCorrelationID="TX-A1B2C3D4"<br/>JMSReplyTo=jms/CreditResponseQueue

    Note over BPEL: consumer.receive(15000) L84<br/>selector: JMSCorrelationID='TX-A1B2C3D4'<br/>BLOCKING on jms/CreditResponseQueue

    CRQ->>Credit: consumer.receive(1000) L74<br/>Message arrives

    Note over Credit: getJMSCorrelationID() L82<br/>extractElementValue("ssn") L88<br/>Business Logic L92-97<br/>buildCreditResponseXml() L100

    Credit->>CRESP: producer.send(replyMessage) L113<br/>JMSCorrelationID="TX-A1B2C3D4"

    CRESP->>BPEL: consumer.receive(15000) L84<br/>Correlation MATCHED

    Note over BPEL: extractElementValue("creditScore") L90<br/>score>=500 → APPROVED L100<br/>buildLoanResponseXml() L109

    BPEL-->>Listener: return LoanResponse XML

    Listener->>LRESP: producer.send(replyMessage) L102<br/>JMSCorrelationID="TX-A1B2C3D4"

    LRESP->>Client: consumer.receive(30000) L85<br/>Correlation MATCHED

    Note over Client: getText() → LoanResponse XML L88<br/>Verified CorrelationID L90
```

---

## 5. JMS Queue Routing Table

| Queue JNDI Name | JCA Config File | WSDL File | Producer (Java) | Consumer (Java) |
|------------------|-----------------|-----------|-----------------|-----------------|
| `jms/LoanRequestQueue` | `ConsumeLoanRequest_jms.jca` | `ConsumeLoanRequest.wsdl` | `LoanApprovalClient.java` L76 | `LoanOrchestratorListener.java` L75 |
| `jms/CreditRequestQueue` | `ProduceCreditCheck_jms.jca` | `ProduceCreditCheck.wsdl` | `LoanQueueOrchestratorBpel.java` L76 | `CreditServiceListener.java` L74 |
| `jms/CreditResponseQueue` | `ConsumeCreditResponse_jms.jca` | `ConsumeCreditResponse.wsdl` | `CreditServiceListener.java` L113 | `LoanQueueOrchestratorBpel.java` L84 |
| `jms/LoanResponseQueue` | `ProduceLoanResponse_jms.jca` | `ProduceLoanResponse.wsdl` | `LoanOrchestratorListener.java` L102 | `LoanApprovalClient.java` L85 |

---

## 6. Correlation ID Propagation Chain

The `JMSCorrelationID` is the critical thread linking all asynchronous messages to the same transaction instance.

```
LoanApprovalClient.java L64       →  Generates "TX-A1B2C3D4"
    │
    ├─ L73: setJMSCorrelationID("TX-A1B2C3D4")  on LoanRequest message
    │                                              → jms/LoanRequestQueue
    │
    ▼
LoanOrchestratorListener.java L83 →  Extracts "TX-A1B2C3D4" via getJMSCorrelationID()
    │
    ├─ L89: Passes to bpelEngine.orchestrate(..., "TX-A1B2C3D4")
    │
    ▼
LoanQueueOrchestratorBpel.java L74 → Sets "TX-A1B2C3D4" on CreditRequest message
    │                                              → jms/CreditRequestQueue
    │
    ▼
CreditServiceListener.java L82   →  Extracts "TX-A1B2C3D4" via getJMSCorrelationID()
    │
    ├─ L112: setJMSCorrelationID("TX-A1B2C3D4")  on CreditResponse message
    │                                              → jms/CreditResponseQueue
    │
    ▼
LoanQueueOrchestratorBpel.java L79 → Selector "JMSCorrelationID='TX-A1B2C3D4'" matches
    │                                              ← jms/CreditResponseQueue
    │
    ▼ (returns to LoanOrchestratorListener)
LoanOrchestratorListener.java L101 → Sets "TX-A1B2C3D4" on LoanResponse message
    │                                              → jms/LoanResponseQueue
    │
    ▼
LoanApprovalClient.java L80      →  Selector "JMSCorrelationID='TX-A1B2C3D4'" matches
                                               ← jms/LoanResponseQueue
                                   L90: Verified.
```

---

## 7. Composite Wire Trace

Each `<wire>` in `composite.xml` connects a source endpoint to a target endpoint. Below is each wire with its corresponding Java execution path.

| Wire # | composite.xml Lines | Source URI | Target URI | Java Execution |
|--------|---------------------|------------|------------|----------------|
| 1 | L67-70 | `ConsumeLoanRequest` (Service) | `LoanQueueOrchestratorBpel/ConsumeLoanRequest` | `LoanOrchestratorListener.java` receives → calls `bpelEngine.orchestrate()` |
| 2 | L71-74 | `LoanQueueOrchestratorBpel/ProduceCreditCheck` | `ProduceCreditCheck` (Reference) | `LoanQueueOrchestratorBpel.java` L76 sends to `jms/CreditRequestQueue` |
| 3 | L75-78 | `LoanQueueOrchestratorBpel/ConsumeCreditResponse` | `ConsumeCreditResponse` (Reference) | `LoanQueueOrchestratorBpel.java` L84 receives from `jms/CreditResponseQueue` |
| 4 | L79-82 | `LoanQueueOrchestratorBpel/ProduceLoanResponse` | `ProduceLoanResponse` (Reference) | `LoanOrchestratorListener.java` L102 sends to `jms/LoanResponseQueue` |

---

## 8. JNDI Context Configuration Chain

All Java classes use `JndiHelper.java` as the single source of JNDI configuration:

```
JndiHelper.java
├── DEFAULT_INITIAL_CONTEXT_FACTORY = "weblogic.jndi.WLInitialContextFactory"    (L15)
├── DEFAULT_PROVIDER_URL            = "t3://localhost:7001"                       (L16)
├── DEFAULT_CONNECTION_FACTORY_JNDI = "eis/wls/Queue"                            (L17)
│
├── getInitialContext()  (L25)  ←── Called by:
│   ├── LoanApprovalClient.java          L42
│   ├── LoanOrchestratorListener.java    L39
│   ├── LoanQueueOrchestratorBpel.java   L56
│   └── CreditServiceListener.java       L39
│
└── getConnectionFactoryJndi()  (L59) ←── Called by:
    ├── LoanApprovalClient.java          L45
    ├── LoanOrchestratorListener.java    L42
    ├── LoanQueueOrchestratorBpel.java   L58
    └── CreditServiceListener.java       L42
```

Override via JVM system properties:
```bash
-Djava.naming.factory.initial=weblogic.jndi.WLInitialContextFactory
-Djava.naming.provider.url=t3://soaserver:7001
-Djava.naming.security.principal=weblogic
-Djava.naming.security.credentials=welcome1
-Djms.connection.factory=eis/wls/Queue
```

---

## 9. Startup Order

To run the full end-to-end flow, start the JVM processes in this order:

| Order | Process | Java Class | Queues Used |
|-------|---------|------------|-------------|
| 1 | Credit Service | `CreditServiceListener.main()` | Listens: `jms/CreditRequestQueue` → Replies: `jms/CreditResponseQueue` |
| 2 | Orchestrator | `LoanOrchestratorListener.main()` | Listens: `jms/LoanRequestQueue` → Invokes: Credit queues → Replies: `jms/LoanResponseQueue` |
| 3 | Client | `LoanApprovalClient.main()` | Sends: `jms/LoanRequestQueue` → Waits: `jms/LoanResponseQueue` |
