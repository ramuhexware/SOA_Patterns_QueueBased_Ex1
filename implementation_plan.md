# Oracle SOA Composite & Java JMS Integration Pattern

This plan describes the implementation of both the physical Oracle SOA Suite composite metadata files and the corresponding Java integration points, aligning with the architectural design defined in [jms_jca_approach_plan.md](file:///c:/ramu/Project_Assignment/RapidX/FreddeMac_Project_RapidX/Work/SOA_Example_Patterns_Research/SOA_Patterns_Research_QueueBased/SOA_Patterns_QueueBased_Ex1/jms_jca_approach_plan.md).

---

## Proposed Changes

We will restructure `SOA_Patterns_QueueBased_Ex1` to contain two main directories:
1. `soa-composite/`: Houses the physical Oracle SOA Suite 12c composite files (BPEL, WSDLs, JCAs, XSDs).
2. `src/` & `pom.xml`: Houses the Java application code (Client, Listener, and Utilities) interacting with the WebLogic JMS queues.

### Workspace File Structure

```
SOA_Patterns_QueueBased_Ex1/
├── pom.xml
├── soa-composite/                              <-- Oracle SOA Suite Component Files
│   ├── composite.xml                           <-- Composite Wiring & Bindings
│   ├── LoanQueueOrchestratorBpel.bpel          <-- BPEL Orchestration & Correlation logic
│   ├── LoanQueueOrchestratorBpel.componentType <-- BPEL Component Contract
│   ├── ConsumeLoanRequest.wsdl                 <-- Inbound JMS WSDL Interface
│   ├── ConsumeLoanRequest_jms.jca              <-- Inbound JMS JCA Adapter config
│   ├── ProduceCreditCheck.wsdl                 <-- Outbound Credit Request WSDL
│   ├── ProduceCreditCheck_jms.jca              <-- Outbound Credit Request JCA config
│   ├── ConsumeCreditResponse.wsdl              <-- Inbound Credit Response WSDL
│   ├── ConsumeCreditResponse_jms.jca            <-- Inbound Credit Response JCA config
│   ├── ProduceLoanResponse.wsdl                <-- Outbound Client Reply WSDL
│   ├── ProduceLoanResponse_jms.jca             <-- Outbound Client Reply JCA config
│   └── LoanSchemas.xsd                         <-- Shared XML Data Schema Types
│
└── src/                                        <-- Java Client & Service Applications
    └── main/java/com/freddiemac/jms/
        ├── client/
        │   └── LoanApprovalClient.java         <-- Client publishing requests
        ├── service/
        │   └── CreditServiceListener.java      <-- Mock Credit Check microservice
        └── util/
            └── JndiHelper.java                 <-- Configurable JNDI lookup utility
```

---

### SOA Composite Components to Generate

#### [NEW] [composite.xml](file:///c:/ramu/Project_Assignment/RapidX/FreddeMac_Project_RapidX/Work/SOA_Example_Patterns_Research/SOA_Patterns_Research_QueueBased/SOA_Patterns_QueueBased_Ex1/soa-composite/composite.xml)
Wiring configuration defining services (Inbound JMS Adapters), component mappings (BPEL Orchestrator), references (Outbound JMS Adapters), and links between them.

#### [NEW] [LoanQueueOrchestratorBpel.bpel](file:///c:/ramu/Project_Assignment/RapidX/FreddeMac_Project_RapidX/Work/SOA_Example_Patterns_Research/SOA_Patterns_Research_QueueBased/SOA_Patterns_QueueBased_Ex1/soa-composite/LoanQueueOrchestratorBpel.bpel)
The physical WS-BPEL 2.0 executable definition which uses `<correlationSets>` to pause and resume the process instance when awaiting asynchronous JMS messages.

#### [NEW] [LoanSchemas.xsd](file:///c:/ramu/Project_Assignment/RapidX/FreddeMac_Project_RapidX/Work/SOA_Example_Patterns_Research/SOA_Patterns_Research_QueueBased/SOA_Patterns_QueueBased_Ex1/soa-composite/LoanSchemas.xsd)
Defines structural layout of request/response payloads: `LoanRequest`, `LoanResponse`, `CreditRequest`, and `CreditResponse`.

#### [NEW] JCA Adapters and WSDLs:
- **ConsumeLoanRequest_jms.jca / ConsumeLoanRequest.wsdl**: Subscribes to `jms/LoanRequestQueue`.
- **ProduceCreditCheck_jms.jca / ProduceCreditCheck.wsdl**: Publishes credit check requests to `jms/CreditRequestQueue`.
- **ConsumeCreditResponse_jms.jca / ConsumeCreditResponse.wsdl**: Correlates credit rating responses from `jms/CreditResponseQueue`.
- **ProduceLoanResponse_jms.jca / ProduceLoanResponse.wsdl**: Returns calculated results to `jms/LoanResponseQueue`.

---

## Verification Plan

### Automated Tests
1. Run compilation to ensure all Java classes compile without error:
   ```bash
   mvn clean compile
   ```
2. Verify XML structural validity of the generated SOA files.
