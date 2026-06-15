# Technical Documentation: hubspot-upsert-lambda-prod-enqueue

> **Component:** Vetro FiberMap Webhook Gateway Ingestion  
> **Trigger:** HTTP POST `/enqueue` (API Gateway)  
> **Target Queue:** AWS SQS (`QUEUE_URL` environment variable)  
> **Classification:** Confidential  

---

## 1. Overview

The `hubspot-upsert-lambda-prod-enqueue` function serves as an entry-point Webhook Ingestion API. Its primary responsibility is to accept incoming HTTP POST payloads sent by Vetro FiberMap, safely buffer/enqueue them to an AWS SQS queue, and return an immediate confirmation response. 

This decoupling ensures high availability, instant webhook acknowledgment, and rate-resilience against HubSpot API limitations by separating ingestion from actual CRM upsert operations.

---

## 2. Ingestion Flow

```mermaid
graph TD
    A[Vetro Webhook POST Call] --> B[Parse Event Body JSON]
    B --> C[Validate JSON Payload]
    C --> D[Prepare SQS Message Body]
    D --> E[Call sqs.sendMessage to target SQS]
    E -->|Success| F[Return HTTP 200 OK]
    E -->|Failure| G[Return HTTP 500 Internal Error]
```

### Step 1: Webhook Payload Capture
* The Lambda parses the incoming request body (`event.body`) which contains raw customer contact and physical address updates from Vetro FiberMap.
```javascript
const payload = JSON.parse(event.body);
```

### Step 2: Enqueue to AWS SQS
* The function pushes the parsed payload to the SQS queue defined by the `QUEUE_URL` environment variable:
```javascript
await sqs.sendMessage({
  QueueUrl: QUEUE_URL,
  MessageBody: JSON.stringify(payload),
}).promise();
```
* **AWS SDK version:** Node.js AWS-SDK v2 (`aws-sdk`).

### Step 3: Response Return
* On successful queue insertion, it returns a `200 OK` response with a confirmation message:
  ```json
  { "message": "Payload enqueued successfully" }
  ```
* On execution error (e.g. invalid JSON or SQS delivery failures), it catches the error and returns a `500 Server Error`:
  ```json
  { "error": "Error message description" }
  ```

---

## 3. Configuration & Infrastructure Details

* **Runtime:** Node.js 20.x
* **Trigger Endpoint:** HTTP POST `/enqueue` via API Gateway
* **Environment Variables:**
  * `QUEUE_URL`: The absolute ARN/URL of the target AWS SQS queue (e.g. `hubspot-upsert-lambda-prod-queue`).

> [!NOTE]
> This Lambda function performs no database writes, third-party API queries, formatting, or data validation. The queued message is subsequently consumed and processed by the **`hubspot-upsert-lambda-prod-processQueue`** processor.

---
*End of Documentation*



# Technical Documentation: hubspot-upsert-lambda-prod-processQueue

> **Component:** Vetro FiberMap ➔ HubSpot CRM Queue Processor  
> **Trigger:** AWS SQS Event Trigger  
> **Target Objects:** Contacts (Native), Address (Custom Object `2-39097147`)  
> **Classification:** Confidential  

---

## 1. Overview

The `hubspot-upsert-lambda-prod-processQueue` function is an event-driven AWS Lambda processor triggered by messages from an SQS queue. It processes webhook payloads received from Vetro FiberMap, upserts corresponding **Contacts** and **Addresses** into HubSpot CRM, and establishes associations between them.

---

## 2. Execution Flow & Logic

```mermaid
graph TD
    A[SQS Message Received] --> B[Parse Event Body JSON]
    B --> C{Verify Vetro_ID exists?}
    C -- No --> D[Log Warning & Skip Record]
    C -- Yes --> E{Check Email Address?}
    E -- Yes --> F[Upsert HubSpot Contact]
    E -- No --> G[Proceed to Address]
    F --> G[Build Title-Cased Address Parts]
    G --> H[Construct full_address property]
    H --> I[Upsert HubSpot Address Custom Object]
    I --> J{Both Contact & Address upserted successfully?}
    J -- Yes --> K[Create HubSpot Association Type 61]
    J -- No --> L[End/Success Log]
    K --> L
```

### Step 1: Parsing & Validation
* The Lambda parses the incoming SQS message body.
* It checks for the presence of `Vetro_ID`. If this key is missing, the record is skipped immediately.
```javascript
if (!data || !data["Vetro_ID"]) {
    console.warn("Missing Vetro_ID — skipping record");
    continue;
}
```

### Step 2: HubSpot Contact Upsert (Conditional)
* If `Email Address` exists in the payload, the function calls `handleContactAddOrUpdate(data)`.
* It calls HubSpot's Batch Upsert API: `/crm/v3/objects/contacts/batch/upsert` with `email` as the identifier property.

| Vetro Payload Key | HubSpot Contact Property | Purpose |
| :--- | :--- | :--- |
| `Email Address` | `email` | Primary Key for matching & updating. |
| `FirstName` | `firstname` | Contact's first name. |
| `LastName` | `lastname` | Contact's last name. |
| `Contact Number` | `phone` | Contact's primary phone number. |

---

### Step 3: HubSpot Address Upsert
* The function always calls `handleAddressAddOrUpdate(data)`.
* It dynamically formats address components to **Title Case** and constructs the `full_address` field by filtering out empty strings and joining them with commas:
```javascript
const addressParts = [
    toTitleCase(data["addressLine1"]),
    data["addressLine2"] ? toTitleCase(data["addressLine2"]) : null,
    toTitleCase(data["city"]),
    toTitleCase(data["state"]),
    data["zip"],
    toTitleCase(data["Country"])
];
const full_address = addressParts.filter(part => part && part.trim() !== '').join(', ');
```
* It calls HubSpot's Custom Object Batch Upsert API: `/crm/v3/objects/2-39097147/batch/upsert` with `vetro_id` as the identifier property.

| Vetro Payload Key | HubSpot Address Property | Type / Selected Value / Transformation Logic |
| :--- | :--- | :--- |
| `Vetro_ID` | `vetro_id` | String. Primary identifier for matching. |
| `sonar_address_id` | `sonar_address_id` | String/Integer. Linked Sonar address ID (if exists). |
| *Computed String* | `full_address` | String. Title-Cased comma-separated address string. |
| `addressLine1` | `address_line_1` | String. Converted to Title Case. |
| `addressLine2` | `address_line_2` | String. Converted to Title Case (if defined). |
| `city` | `city` | String. Converted to Title Case. |
| `state` | `state` | String. State code (copied as-is). |
| `zip` | `zip` | String. Zip code (copied as-is). |
| `Country` | `country` | String. Country name/code. |
| `Service Group` | `service_group` | String. Service classification group classification. |
| `readiness_status_ID` | `address_status` | String/Integer. Deployment readiness status code. |
| `salesperson` | `lead_source` | String. Sales rep name representing the lead source. |
| `address_latitude` | `latitude` | Decimal. Address latitude coordinate. |
| `address_longitude` | `longitude` | Decimal. Address longitude coordinate. |
| `Building Type` | `building_type` | String. Building type categorization (e.g. Single Family). |

---

### Step 4: Contact & Address Association
* If both objects are successfully created/updated in HubSpot, the function links them:
* **Object Types:** Contact ➔ Address Custom Object (`2-39097147`)
* **Association Type ID:** `61`
```javascript
if (contactResp?.results[0]?.id && addressResp?.results[0]?.id) {
    await createAssociation(contactResp.results[0].id, addressResp.results[0].id, 'contacts', '2-39097147', 61);
}
```

---
*End of Documentation*


# Technical Documentation: sonar-hubspot-integration-prod-accountProcessor

> **Component:** Sonar Software ➔ HubSpot Account Sync & Cascade Processor  
> **Trigger:** AWS SQS Queue Event Trigger (`account-queue`)  
> **Target Object:** Account (Custom Object `2-39098048`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-accountProcessor` function is the core synchronization engine of the integration. Triggered asynchronously by SQS messages (`account.created` and `account.updated`), it updates the HubSpot Custom Account object. 

Additionally, when processing a brand-new account creation, it performs a full cascade sync that fetches and creates all linked addresses, contacts, jobs (deals), and services (line items) associated with that account.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Account Event Received] --> B[Parse Event JSON]
    B --> C{Eligible Group 1/2 & Status?}
    C -- No --> D[Log & Skip Sync]
    C -- Yes --> E[Search HubSpot Account by sonar_account_id]
    E --> F{Match found?}
    F -- Yes --> G[Compare Timestamps]
    F -- No --> H[Set isUpdate = false]
    G --> I{HubSpot version newer?}
    I -- Yes --> J[Log & Skip Update]
    I -- No --> K[Set isUpdate = true]
    H --> L[Fetch Custom Fields 24, 28, 34, 35, 45 from Sonar]
    K --> L
    L --> M[Validate Sales Rep dropdown in HubSpot]
    M --> N{Is Sales Rep Valid?}
    N -- Yes --> O[Map sales_rep property]
    N -- No --> P{order_source contains d2d?}
    P -- Yes --> Q[Map sales_rep to d2d_sales_rep]
    P -- No --> R[Leave Sales Rep properties empty]
    O --> S[Construct Payload & Call HubSpot API]
    Q --> S
    R --> S
    S --> T{account_status_id === 21?}
    T -- Yes --> U[Cascade update associated deals to Cancelled stage 257074435]
    T -- No --> V{isUpdate === false?}
    U --> V
    V -- Yes --> W[Cascade Full Sync: Addresses, Contacts, Jobs, Services]
    V -- No --> X[End Process]
    W --> X
```

---

## 3. Account Eligibility & Filtering

To restrict synchronization to operational accounts, the handler filters incoming messages against allowed status IDs (`30, 31, 68, 2, 21, 70`) and verifies that the account belongs to **Group 1 or Group 2** within Sonar. Non-eligible accounts are skipped.

---

## 4. Property Mapping Configuration

| Sonar Source Property / Custom Field | HubSpot Custom Account Property | Type / Selected Value / Transformation Logic |
| :--- | :--- | :--- |
| `name` | `account_name` | String. Formatted using Title Case. |
| `account_status_id` | `account_status` | Integer. Sonar status ID number. |
| `account_type_id` | `account_types` | Integer. Account type identifier. |
| `id` | `sonar_account_id` | String/Integer. Primary Sonar identifier. |
| `updated_at` | `last_updated_from_sonar` | ISO Timestamp. Used for version collision prevention. |
| Custom Field `28` | `cancellation_reason` | String. Title Case cancellation reason. |
| Custom Field `34` | `cancellation_date` | Date string. |
| Custom Field `35` | `order_placed_date` | Date string. |
| Custom Field `45` | `order_source` | String (e.g. "D2D"). |
| Custom Field `24` | `sales_rep` | Dropdown option. Validated against active HubSpot options. |
| Custom Field `24` Fallback | `d2d_sales_rep` | String. Populated if `sales_rep` value is invalid but `order_source` contains `"d2d"`. |
| `created_at` | `sonar_account_create_date` | ISO Timestamp of creation date in Sonar. |

---

## 5. Dropdown Validation & Cascading Status Logic

### 5.1 Sales Rep Dropdown Validation
To prevent API submission failures caused by mismatching dropdown options, the processor calls `/crm/v3/properties/2-39098048/sales_rep` to fetch valid values. If the rep name is invalid and the source indicates a door-to-door sales pipeline, it falls back to the `d2d_sales_rep` text field:
```javascript
const isValidSalesRep = validSalesRepOptions.includes(salesRep);
if (isValidSalesRep) {
    validatedSalesRep = salesRep;
} else if (orderSource.toLowerCase().includes("d2d")) {
    salesPerson = salesRep;
}
```

### 5.2 Cancelled Account Stage Cascade
If the incoming account has status `21` (Cancelled), it calls a cascading utility helper `processDealsByAccount` to locate linked Deals in HubSpot and updates their `dealstage` to `257074435` (Cancelled).

---

## 6. Cascade Full Synchronization (Creation Flow)

If `isUpdate === false` (brand-new account in HubSpot), the handler triggers a comprehensive data synchronization to pull linked records via GraphQL:
1. **Addresses Sync:** Syncs physical addresses and links them to the account Custom Object (**Association type `55` / `56`**).
2. **Contacts Sync:** Syncs linked contacts and establishes associations to the account Custom Object (**Type `57` / `58`**) and coordinates with addresses (**Type `61`**).
3. **Jobs (Deals) Sync:** Identifies eligible work orders, creates HubSpot Deals, and links them (**Type `59` / `60`**).
4. **Services (Line Items) Sync:** Fetches recurring services, pulls HubSpot Product matches, links Line Items to Deals (**Type `20`**), and recalculates the Deal `amount`.

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-accountServiceProcessor

> **Component:** Sonar Software ➔ HubSpot Line Item & Deal Pricing Sync  
> **Trigger:** AWS SQS Queue Event Trigger (`accountservice-queue`)  
> **Target Object:** Line Item (Native Object `line_items`) & Deal (Native Object `deals`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-accountServiceProcessor` function synchronizes customer subscription services (Account Services) from Sonar Software to HubSpot CRM as **Line Items** attached to Deals. 

To maintain pricing integrity and prevent race conditions when calculating deal budgets, it implements a DynamoDB distributed locking mechanism, filters out unrelated deals, deduplicates line items, and dynamically recalculates the Deal `amount` property based on the cumulative sum of all linked active line items.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Account Service Event Received] --> B[Acquire DynamoDB Lock in account-service-lock]
    B -->|Lock Busy| C[Save to account-service-retry & Exit]
    B -->|Lock Free| D[Check Parent Account Status]
    D -->|Status 70| E[Skip Sync & Release Lock]
    D -->|Status Eligible| F[Locate HubSpot Deal matching account_id]
    F -->|Restricted Job Type Deal| G[Exclude Deal]
    F -->|No Deal Found| H[Save to account-service-retry & Release Lock]
    F -->|Deal Found| I[Lookup HubSpot Product by sonar_service_id]
    I -->|No Product Found| J[Skip Sync & Release Lock]
    I -->|Product Found| K{Line Item with sonar_account_service_id exists?}
    K -- No --> L[Create Line Item & Link to Deal via Type 20]
    K -- Yes --> M{Linked to correct Deal?}
    M -- Yes --> N[Update Line Item quantity & product]
    M -- No --> O[Delete Line Item, Wait 1s & Recreate Line Item]
    L --> P[Recalculate Deal Amount - Sum quantity * price]
    N --> P
    O --> P
    P --> Q[Update HubSpot Deal amount]
    Q --> R[Release Lock in finally block]
```

---

## 3. Concurrency Protection & Error Retry

### 3.1 Distributed Locking (DynamoDB)
To prevent concurrent webhook triggers from overwriting line item payloads simultaneously, the processor secures a lock in `account-service-lock` with a 60-second Time To Live (TTL). If the lock is held, the event is saved to `account-service-retry` for reprocessing:
```javascript
// Lock acquisition logic
const acquired = await acquireLock(accountServiceID);
if (!acquired) {
    await storeInRetryTable(payload);
    return;
}
```

### 3.2 Automated Scheduled Retry
If deal resolution fails or a product catalog lookup fails, the event is logged in the retry table. A scheduled Lambda function runs every 5 minutes to sweep and re-trigger events in `account-service-retry`.

---

## 4. Deal Filtering & Restricted Job Categories

When searching for the target Deal associated with the account, the processor ignores deals linked to administrative or non-service work orders:
* **Restricted Job Types (Excluded):** `43`, `86`, `87`, `95`, `96`, `41`, `90`, `15`, `47`, `16`, `17`, `88`, `18`, `89`, `42`, `19`, `48`, `20`, `46`, `21`, `22`, `99`, `84`, `85`, `23`, `24`, `49`, `25`, `82`.

---

## 5. Property Mapping Configuration

### 5.1 Line Item Properties:
| Sonar Source Property | HubSpot Line Item Property | Type / Mapping Logic |
| :--- | :--- | :--- |
| `quantity` | `quantity` | Integer. Number of subscriptions ordered. |
| Catalog lookup | `hs_product_id` | String. HubSpot Product ID matching the `sonar_service_id`. |
| `id` | `sonar_account_service_id` | String/Integer. Unique Sonar subscription identifier. |

### 5.2 Deal Properties (Cascading Update):
| Computed Formula | HubSpot Deal Property | Type / Mapping Logic |
| :--- | :--- | :--- |
| $\sum (\text{quantity} \times \text{price})$ | `amount` | Decimal. Recalculated total of all associated, deduplicated line items. |

---

## 6. Deal Amount Recalculation Flow

After a Line Item is upserted, `syncDealAmountWithLineItems(dealId)` performs the following steps:
1. Queries all associated Line Items linked to the target Deal ID.
2. Deduplicates the list, retaining only the newest record for each unique product ID.
3. Computes the sum total ($quantity \times price$) across all items.
4. Performs a HubSpot Deal update to map the calculated value to the deal `amount` property.

---

## 7. HubSpot Association Rules

The processor links line items directly to HubSpot Deals during the POST creation call:
* **Target Object:** Native Object: Deal (`deals`)
* **Association Category:** `HUBSPOT_DEFINED`
* **Association Type ID:** `20` (Line Item ➔ Deal)

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-addressProcessor

> **Component:** Sonar Software ➔ HubSpot Address Sync Processor  
> **Trigger:** AWS SQS Queue Event Trigger (`address-queue`)  
> **Target Object:** Address (Custom Object `2-39097147`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-addressProcessor` function handles the synchronization of physical address records from Sonar Software to HubSpot CRM. Operating asynchronously via SQS events (`address.created` and `address.updated`), it processes payloads, filters out non-physical or unlinked addresses, format address details to Title Case, pulls related Map IDs (Vetro) and classifications from Sonar GraphQL, and syncs them to the HubSpot Address Custom Object.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Address Event Received] --> B[Parse Event JSON]
    B --> C{type === 'PHYSICAL' & addressable_type === 'Account'?}
    C -- No --> D[Skip Record]
    C -- Yes --> E[Query Parent Account Status & Group]
    E --> F{Eligible Group 1/2 & Status?}
    F -- No --> G[Log & Skip Sync]
    F -- Yes --> H[Fetch Custom Fields 31 & 36 from Sonar]
    H --> I[Search Address in HubSpot by vetro_id]
    I --> J{Match found?}
    J -- Yes --> K[Check Timestamps]
    J -- No --> L[Set isUpdate = false]
    K --> M{HubSpot version newer?}
    M -- Yes --> N[Log & Skip Update]
    M -- No --> O[Set isUpdate = true]
    L --> P[Extract State Subdivision & Format Title Case]
    O --> P
    P --> Q[Construct full_address property]
    Q --> R[Call HubSpot API with Payload]
    R -->|Success| S[Establish Account Association Type 56]
    S --> T[End Process]
```

---

## 3. Filtering & Validation Rules

### 3.1 Basic Property Filters
The handler ignores addresses that are not physical or not linked directly to an Account:
```javascript
const sonarAccountId = current.addressable_id;
if (current.addressable_type !== 'Account' || current.type !== 'PHYSICAL') {
    console.log("Skipping address event - not linked to account or not PHYSICAL");
    return;
}
```

### 3.2 Account Group & Status Eligibility Verification
The processor calls the validation helper `isAccountInGroup1Or2AndStatus(accountId)` to confirm if the parent account is in **Group 1 or Group 2** and holds one of the allowed status IDs (`30, 31, 68, 2, 21, 70`). If not met, processing halts.

### 3.3 Custom Fields Fetching
The processor queries Sonar GraphQL to retrieve the following Custom Field values:
* **Custom Field 31:** `vetro_id` (Vetro map ID)
* **Custom Field 36:** `service_group` (Service group status)

---

## 4. Property Mapping Configuration

| Sonar Source Property / Custom Field | HubSpot Address Custom Property | Type / Mapping Logic |
| :--- | :--- | :--- |
| `id` | `sonar_address_id` | String/Integer. Unique Sonar Address ID. |
| `addressable_id` | `account_id` | String/Integer. Associated Parent Account ID. |
| *Computed Parts* | `full_address` | String. Title-Cased comma-separated address string of `[line1, line2, city, state, zip, country]`. |
| `line1` | `address_line_1` | String. Formatted using Title Case. |
| `line2` | `address_line_2` | String. Formatted using Title Case (set to `null` if empty). |
| `city` | `city` | String. Formatted using Title Case. |
| `subdivision` | `state` | String. Extracted state code (e.g. `US_GA` ➔ `GA`). |
| `zip` | `zip` | String. Zip code (copied as-is). |
| `country` | `country` | String. Country name/code. |
| `address_status_id` | `address_status` | Integer. Address status classification code. |
| `latitude` | `latitude` | Decimal. Coordinate coordinates (set to `null` if empty). |
| `longitude` | `longitude` | Decimal. Coordinate coordinates (set to `null` if empty). |
| `serviceable` | `serviceable` | String. Mapped from boolean to `'true'` or `'false'`. |
| `updated_at` | `last_updated_from_sonar` | ISO Timestamp. Used for version verification checks. |
| Custom Field `31` (Vetro ID) | `vetro_id` | String. Mapped from custom field 31 query. |
| Custom Field `36` (Service Group) | `service_group` | String. Mapped from custom field 36 query. |

---

## 5. Address Formatting & Subdivision Splitting

* **State extraction:** The subdivision string in Sonar is split on the underscore character `_` to isolate the state code abbreviation:
```javascript
const state = current.subdivision?.split("_")[1] || "";
```
* **Title Case conversion:** The utility function `toTitleCase` parses components to ensure all addresses are formatted consistently:
```javascript
const toTitleCase = (str) => {
    if (!str) return null;
    return str
        .toLowerCase()
        .split(' ')
        .map(word => word.charAt(0).toUpperCase() + word.slice(1))
        .join(' ');
};
```

---

## 6. HubSpot Association Rules

Once the address is successfully created or updated in HubSpot, the processor establishes a bidirectional relationship to link the custom Address object back to the Account object:
* **Target Object:** Custom Object: Account (`2-39098048`)
* **Association Type ID:** `56` (Address ➔ Account)
```javascript
await createAssociation(response.id, hubspotAccountId, '2-39097147', '2-39098048', 56);
```

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-contactProcessor

> **Component:** Sonar Software ➔ HubSpot Contact Sync Processor  
> **Trigger:** AWS SQS Queue Event Trigger (`contact-queue`)  
> **Target Object:** Contact (Native Object `contacts`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-contactProcessor` function handles the synchronization of customer contacts from Sonar Software to HubSpot CRM. Operating asynchronously via SQS events (`contact.created` and `contact.updated`), it processes payloads, matches them against existing HubSpot contacts, resolves duplicates, formats fields (first/last names), pulls associated contact phone numbers, and maps parent account associations.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Contact Event Received] --> B[Parse Event JSON]
    B --> C{contactable_type === 'Account'?}
    C -- No --> D[Skip Record]
    C -- Yes --> E[Query Parent Account Status & Group]
    E --> F{Eligible Group 1/2 & Status?}
    F -- No --> G[Log & Skip Sync]
    F -- Yes --> H[Search Contact in HubSpot]
    H --> I{Match found by sonar_contact_id?}
    I -- No --> J{Match found by email?}
    J -- No --> K[Set isUpdate = false]
    I -- Yes --> L[Set isUpdate = true & Check timestamps]
    J -- Yes --> L
    L --> M{HubSpot version newer?}
    M -- Yes --> N[Log & Skip Update]
    M -- No --> O[Fetch Phone Number from Sonar]
    K --> O
    O --> P[Split Name into First / Last Name]
    P --> Q[Call HubSpot API with Payload]
    Q -->|Success| R[Establish Account Association Type 58]
    Q -->|Conflict HTTP 409/400| S[Resolve ID Conflict & Retry Update]
    S --> R
```

---

## 3. Core Rules & Processing Steps

### 3.1 Account Eligibility Verification
Before syncing, the function determines the associated Account ID and checks whether the account is active and categorized in **Group 1 or Group 2** with allowed status IDs (`30, 31, 68, 2, 21, 70`):
```javascript
if (object?.contactable_type === 'Account') {
    return object?.contactable_id;
}
```

### 3.2 HubSpot Search & Timestamp Verification
To avoid overwriting newer HubSpot updates with stale webhook payloads, the processor searches by:
1. `sonar_contact_id`
2. `email` (as fallback)

If found, it checks `last_updated_from_sonar` to skip updates if HubSpot holds a more recent version.

### 3.3 Name Splitting & Formatting
The full `name` string from Sonar is dynamically split into `firstname` and `lastname` on the first space, then formatted using **Title Case**:
```javascript
const firstName = current.name.split(" ")[0];
const lastName = current.name.split(" ")[1] || "";
```

---

## 4. Property Mapping Configuration

| Sonar Source Property | HubSpot Contact Property | Type / Mapping Logic |
| :--- | :--- | :--- |
| `id` | `sonar_contact_id` | String/Integer. Unique identifier from Sonar. |
| `contactable_id` | `account_id` | String/Integer. Parent Sonar Account ID. |
| `email_address` | `email` | String. Email identifier (used for search matching). |
| `updated_at` | `last_updated_from_sonar` | ISO Timestamp. Used for version verification. |
| `name` (first part) | `firstname` | String. Formatted using Title Case. |
| `name` (last part) | `lastname` | String. Formatted using Title Case. |
| Phone API Lookup | `phone` | String. Phone number fetched from Sonar GraphQL. |
| Hardcoded | `trigger_lead_creation` | String. Always set to `"yes"`. |
| Custom Field `101` (from Account) | `system_source` | String. Mapped from parent account's system source. |

---

## 5. Conflict Resolution & Error Handling

If the HubSpot API throws a collision error (e.g. Email exists on another contact or `sonar_contact_id` is assigned to a different record), the Lambda runs a cleanup process:
1. Identifies the conflicting record's internal ID.
2. Clears the `sonar_contact_id` property on the conflicting record (`sonar_contact_id: ""`).
3. Re-routes the patch update directly to the correct contact.

```javascript
// Example clearing conflicting ID
await callHubSpotAPI({
    path: `/crm/v3/objects/contacts/${conflictingId}`,
    method: 'PATCH'
}, {
    properties: { sonar_contact_id: "" }
});
```

---

## 6. HubSpot Association Rules

Once upserted, the processor ensures the contact is associated with the parent Custom Account object:
* **Target Object:** Custom Object: Account (`2-39098048`)
* **Association Type ID:** `58` (Contact ➔ Account)
* **Optional Association:** `61` (Contact ➔ Address) — established when addressing matches within full account sync cycles.

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-customFieldProcessor

> **Component:** Sonar Software ➔ HubSpot Custom Field Updates Sync  
> **Trigger:** AWS SQS Queue Event Trigger (`customfield-queue`)  
> **Target Objects:** Accounts (`2-39098048`), Deals (`deals`), Addresses (`2-39097147`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-customFieldProcessor` function listens to change notifications on Sonar Custom Fields (`customfielddata.created` and `customfielddata.updated` webhook events). Operating asynchronously via SQS, it intercepts field modifications, identifies the associated parent entity in HubSpot, maps the Sonar values to corresponding HubSpot properties, and executes localized PATCH updates.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Custom Field Event Received] --> B[Parse Event JSON]
    B --> C{Custom Field ID allowed?}
    C -- No --> D[Skip Record & Exit]
    C -- Yes --> E[Map customfielddataable_type to HubSpot Object Type]
    E --> F[Search matching HubSpot Object by Identity Key]
    F -->|Object Not Found| G[Save to customfield-retry DynamoDB table & Exit]
    F -->|Object Found| H[Apply Property Mapping & Transformations]
    H --> I[Call HubSpot PATCH Endpoint]
    I -->|Success| J[Log Success & End Process]
    I -->|Failure| K[Throw Error for SQS Retry]
```

---

## 3. Custom Field Routing & Target Resolution

### 3.1 Allowed Custom Field IDs Filter
Only updates on specific integration-relevant Custom Fields are processed:
* **Allowed Field IDs:** `24`, `28`, `31`, `34`, `35`, `36`, `45`.
```javascript
const allowedCustomFields = [28, 24, 34, 35, 31, 36, 45];
if (!allowedCustomFields.includes(current.custom_field_id)) {
    console.log(`Custom field ${current.custom_field_id} is not for integration. Skipping.`);
    return;
}
```

### 3.2 Target HubSpot Object Mappings
Based on the Sonar `customfielddataable_type`, the processor determines which target HubSpot object to search and update:

| Sonar Entity Type (`customfielddataable_type`) | HubSpot Target Object Type | Identity Search Key (`propertyName`) |
| :--- | :--- | :--- |
| `Account` | Custom Account (`2-39098048`) | `sonar_account_id` |
| `Job` | Native Deal (`deals`) | `sonar_job_id` |
| `Address` | Custom Address (`2-39097147`) | `sonar_address_id` |

---

## 4. Property Mapping Configuration

When an event triggers, the parsed value (`current.value`) maps to properties based on the `custom_field_id` rules:

| Sonar Field ID | Target HubSpot Object | HubSpot Property Name | Type / Transformation Logic |
| :--- | :--- | :--- | :--- |
| **`28`** | Account | `cancellation_reason` | String. Converted to Title Case. |
| **`24`** | Account | `sales_rep` | Dropdown value (maps salesperson). |
| **`34`** | Account | `cancellation_date` | Date string. |
| **`35`** | Account | `order_placed_date` | Date string. |
| **`31`** | Address | `vetro_id` | String. Mapped map ID key. |
| **`36`** | Address | `service_group` | String. Group category ID. |
| **`45`** | Account | `order_source` | String (e.g. "D2D"). |

---

## 5. Error Management & Concurrency Retry

If a webhook event for a custom field update is received before the parent HubSpot object has been created (race condition), the processor saves the message to the retry table:
* **DynamoDB Target Table:** `customfield-retry`
* **Partition Key:** `custom_field_data_id`
```javascript
if (!hubspotObjectId) {
    console.log(`No matching HubSpot object found for Sonar ID: ${sonarObjectId}. Saving for retry.`);
    await putCustomFieldRetry({
        customFieldID: current.id,
        customfielddataable_id: current.customfielddataable_id,
        customfielddataable_type: current.customfielddataable_type,
        payload: eventPayload,
    });
    return;
}
```
* A scheduled sync Lambda function (`sonar-hubspot-integration-prod-retryCustomField`) scans this table every 5 minutes and attempts reprocessing.

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-jobProcessor

> **Component:** Sonar Software ➔ HubSpot Deal Sync Processor  
> **Trigger:** AWS SQS Queue Event Trigger (`job-queue`)  
> **Target Object:** Deal (Native Object `deals`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-jobProcessor` function is responsible for synchronizing installation work orders (Jobs) from Sonar Software to HubSpot CRM as **Deals**. Operating asynchronously via SQS events (`job.created` and `job.updated`), it parses details, filters out unallowed job categories, determines pipeline stages, constructs deal names dynamically, and establishes associations with parent custom accounts.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Job Event Received] --> B[Parse Event JSON]
    B --> C{jobbable_type === 'Account' & job_type_id allowed?}
    C -- No --> D[Skip Record]
    C -- Yes --> E[Query Parent Account Group]
    E --> F{Parent in Group 1/2?}
    F -- No --> G[Log & Skip Sync]
    F -- Yes --> H[Search Deal in HubSpot by sonar_deal_id]
    H --> I{Match found?}
    I -- Yes --> J[Check Timestamps]
    I -- No --> K[Set isUpdate = false]
    J --> L{HubSpot version newer?}
    L -- Yes --> M[Log & Skip Update]
    L -- No --> N[Set isUpdate = true]
    K --> O[Determine Deal Stage & Deal Name]
    N --> O
    O --> P[Construct Payload & Call HubSpot API]
    P -->|Success| Q[Establish Account Association Type 60]
    Q --> R[End Process]
```

---

## 3. Filtering & Allowed Job Categories

### 3.1 Allowed Job Types
The integration only processes work orders associated with installation services. Other job categories are ignored:
* **Allowed Job Types:** `39`, `40`, `104`, `105`, `106`, `107`, `149`, `150`.
```javascript
const allowedJobTypes = [39, 40, 104, 105, 106, 107, 149, 150];
if (!allowedJobTypes.includes(parseFloat(current.job_type_id))) {
    console.log(`Skipping job ${current.id} - job type not allowed`);
    return;
}
```

### 3.2 Account Group check
The function calls `isAccountInGroup1Or2(accountId)` to verify the associated parent account belongs to **Group 1 or Group 2** in Sonar before executing the sync.

---

## 4. Property Mapping Configuration

| Sonar Source Property / File Lookup | HubSpot Deal Property | Type / Mapping Logic |
| :--- | :--- | :--- |
| Dynamic construction | `dealname` | String. Formatted as `[Account Name] + " " + [Job Type Name]`. Job type name is mapped from `job_type.json`. |
| `id` | `sonar_deal_id` | String/Integer. Unique Sonar Job ID. |
| Status-based lookup | `dealstage` | Integer. Dynamic Deal pipeline stage code. |
| `complete` | `job_complete` | Boolean. True/false completion flag. |
| `completed_successfully` | `completed_successfully` | Boolean. True/false success flag. |
| `job_type_id` | `job_type` | Integer. Unique Sonar Job type classification ID. |
| `jobbable_id` | `account_id` | String/Integer. Parent Sonar Account ID. |
| `length_in_minutes` | `job_duration__minutes_` | Integer. Total duration in minutes. |
| `scheduled_datetime` | `schedule_date` | ISO Timestamp of scheduled execution. |
| `updated_at` | `last_updated_from_sonar` | ISO Timestamp. Used for version collision prevention. |
| `completion_datetime` | `completion_date` | ISO Timestamp of completion date-time. |

---

## 5. Deal Stage Mappings

The Deal pipeline stage is determined dynamically based on the job completion fields and the parent account status:

| Condition | Deal Stage ID | Deal Stage Label |
| :--- | :--- | :--- |
| `scheduled_datetime !== null` AND `complete === false` | `257074432` | Scheduled |
| `complete === true` | `257074434` | Completed |
| Associated parent account status is Cancelled (`21`) | `257074435` | Cancelled |

---

## 6. HubSpot Association Rules

Upon successful creation or update of the Deal record, the processor links the deal to the parent custom Account object in HubSpot:
* **Target Object:** Custom Object: Account (`2-39098048`)
* **Association Type ID:** `60` (Deal ➔ Account)
```javascript
await createAssociation(response.id, hubSpotAccountId, 'deals', '2-39098048', 60);
```

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-phoneProcessor

> **Component:** Sonar Software ➔ HubSpot Contact Phone Sync Processor  
> **Trigger:** AWS SQS Queue Event Trigger (`phone-queue`)  
> **Target Object:** Contact (Native Object `contacts` - Property: `phone`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-phoneProcessor` function handles the synchronization of phone number updates from Sonar Software to HubSpot CRM. Operating asynchronously via SQS events (`phonenumber.created` and `phonenumber.updated`), it updates the `phone` property on corresponding HubSpot contact records. 

To prevent race conditions when a contact and phone number are created simultaneously, it utilizes an initial execution delay and queue-based retry strategy.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[SQS Phone Event Received] --> B[Reset Performance Metrics]
    B --> C[Wait 3 Seconds - sleep 3000]
    C --> D[Parse Event body JSON]
    D --> E[Search HubSpot Contact by sonar_contact_id]
    E --> F{Contact Found?}
    F -- No --> G[Log Warning & Throw Error]
    G --> H[Message returns to SQS Queue for retry]
    F -- Yes --> I[Prepare Contact Update options & payload]
    I --> J[Call HubSpot API PATCH Endpoint]
    J -->|Success| K[Push Performance Metrics to CloudWatch]
    K --> L[Wait 300ms before next record]
    L --> M[End Process]
```

---

## 3. Core Synchronization Rules

### 3.1 Initial Wait Delay (Race Condition Prevention)
When a contact is newly registered in Sonar, the webhook notifications for contact creation and phone number addition may arrive simultaneously. 
* To ensure the contact creation completes first, the processor sleeps for **3 seconds** (`3000ms`) before proceeding:
```javascript
exports.handler = async (event) => {
    for (const record of event.Records) {
        resetMetrics();
        await sleep(3000);
        // continue processing...
```

### 3.2 HubSpot Contact Lookup & Queue Retry
The processor searches HubSpot using the `sonar_contact_id` identifier. If the contact record does not exist in HubSpot, the function throws an error, forcing SQS to return the message to the queue for a retry at a later time:
```javascript
const hubspotRecord = await searchHubSpot('contacts', 'sonar_contact_id', sonarContactId, 0, false, false);
const contactId = hubspotRecord?.id;

if (!contactId) {
    const errMsg = `No HubSpot contact found for sonarContactId: ${sonarContactId}. Will retry later.`;
    console.warn(errMsg);
    throw new Error(errMsg); // Triggers SQS redelivery
}
```

---

## 4. Property Mapping Configuration

| Sonar Event Variable | HubSpot Contact Property | Mapping / Transformation Logic |
| :--- | :--- | :--- |
| `contact_id` | `sonar_contact_id` | Used as the search query key to find the contact record. |
| `number` | `phone` | String. Set directly as the contact's phone number. |

---

## 5. Metrics & CloudWatch Monitoring

The function monitors API execution metrics (calls made and latency durations for both Sonar GraphQL and HubSpot REST APIs). On successful execution, it pushes custom metrics to CloudWatch before waiting 300ms to process any remaining batch records:
```javascript
// Push the custom metrics to CloudWatch
await pushCustomMetrics(process.env.AWS_LAMBDA_FUNCTION_NAME);
await sleep(300);
```

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-retryAccountService

> **Component:** Scheduled Retry Automation for Line Items & Deal Pricing  
> **Trigger:** CloudWatch Events (Cron: rate 5 minutes)  
> **Target Table:** DynamoDB (`account-service-retry`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-retryAccountService` function is a scheduled maintenance Lambda function. Its main purpose is to process failed or delayed account service (subscription) events stored in the `account-service-retry` DynamoDB table. 

This resolves race conditions where billing subscription event notifications arrive at the webhookHandler before the parent installation Deal (Job) has been created in HubSpot.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[CloudWatch Schedule Trigger - 5 Min] --> B[Scan account-service-retry DynamoDB Table]
    B --> C{Items Found?}
    C -- No --> D[Log Completed & Exit]
    C -- Yes --> E[Loop over items]
    E --> F[Extract event_type & original SQS payload]
    F --> G{event_type === 'accountservice.deleted'?}
    G -- Yes --> H[Call handleAccountServiceDelete]
    G -- No --> I[Call handleAccountServiceAddOrUpdate]
    H --> J{Reprocess Successful?}
    I --> J
    J -- Yes --> K[Delete item from DynamoDB table]
    J -- No --> L[Keep item in table & Log Error]
    K --> M{More Items?}
    L --> M
    M -- Yes --> E
    M -- No --> D
```

---

## 3. Core Execution Details

### 3.1 Scanning & Conditional Dispatching
* The function executes a Scan operation on the table designated by the `ACCOUNT_SERVICE_RETRY_TABLE` environment variable.
* For each retrieved item, it determines the execution path based on `event_type`:
  * **Deletion Events:** Calls `handleAccountServiceDelete(payload, putAccountServiceRetry)`.
  * **Creation/Update Events:** Calls `handleAccountServiceAddOrUpdate(payload, putAccountServiceRetry)`.
* **Success Condition:** If the reprocessing executes successfully, the item is deleted from the table using `account_service_id` as the primary key:
```javascript
const deleteParams = {
    TableName: process.env.ACCOUNT_SERVICE_RETRY_TABLE,
    Key: { account_service_id: item.account_service_id },
};
await dynamodb.delete(deleteParams).promise();
```
* **Failure Condition:** If the update fails (e.g. the HubSpot Deal is still missing), the item remains in the table for reprocessing in the next 5-minute cycle.

---

## 4. Mapped Properties Retried by the Function

The function retries updates on the following properties when target HubSpot Deals become available:

### 4.1 HubSpot Line Item (`line_items`) Properties
| Sonar Payload Field | HubSpot Property Name | Type / Mapping Logic |
| :--- | :--- | :--- |
| `quantity` | `quantity` | Integer. Number of subscriptions ordered. |
| Linked product lookup | `hs_product_id` | String. HubSpot Product Catalog ID matching `sonar_service_id`. |
| `id` | `sonar_account_service_id` | String/Integer. Unique Sonar subscription identifier. |

### 4.2 HubSpot Deal (`deals`) Properties (Cascading Update)
| Computed Formula | HubSpot Deal Property | Type / Mapping Logic |
| :--- | :--- | :--- |
| $\sum (\text{quantity} \times \text{price})$ | `amount` | Decimal. Recalculated total of all associated, deduplicated line items. |

---

## 5. Pricing Recalculation Cascade

Once a Line Item is successfully attached to the target Deal, the retry engine runs `syncDealAmountWithLineItems(dealId)` to re-calculate the Deal pricing budget:
1. Fetches all associated Line Items linked to the Deal ID.
2. Removes duplicate line items (retains the newest version of each unique product).
3. Computes the sum of all ($quantity \times price$) line items.
4. Updates the Deal's `amount` property in HubSpot with the calculated total sum.

---

## 6. HubSpot Association Rules

Upon creating the Line Item, the retry processor establishes a relationship linking the Line Item to the target Deal:
* **Target Object:** Native Object: Deal (`deals`)
* **Association Category:** `HUBSPOT_DEFINED`
* **Association Type ID:** `20` (Line Item ➔ Deal)

---
*End of Documentation*



# Technical Documentation: sonar-hubspot-integration-prod-retryCustomField

> **Component:** Scheduled Retry Automation for Custom Fields  
> **Trigger:** CloudWatch Events (Cron: rate 5 minutes)  
> **Target Table:** DynamoDB (`customfield-retry`)  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-retryCustomField` function is a scheduled maintenance Lambda function. Its main purpose is to process failed or delayed custom field sync updates stored in the `customfield-retry` DynamoDB table. 

This helps resolve race conditions where custom field update notifications (e.g. Sales Rep, cancellation date) arrive at the webhookHandler before the parent custom object record (such as an Account or Address) is created in HubSpot.

---

## 2. Processor Flow & Logic

```mermaid
graph TD
    A[CloudWatch Schedule Trigger - 5 Min] --> B[Scan customfield-retry DynamoDB Table]
    B --> C{Items Found?}
    C -- No --> D[Log Completed & Exit]
    C -- Yes --> E[Loop over items]
    E --> F[Extract custom_field_data_id & SQS payload]
    F --> G[Call handleCustomFieldAddOrUpdate]
    G -->|Reprocess Successful| H[Delete item from DynamoDB table]
    G -->|Reprocess Failed| I[Keep item in table & Log Error]
    H --> J{More Items?}
    I --> J
    J -- Yes --> E
    J -- No --> D
```

---

## 3. Core Execution Details

### 3.1 Scanning & Loop Reprocessing
* The function executes a Scan operation on the table designated by the `CUSTOM_FIELD_RETRY_TABLE` environment variable.
* For each retrieved record, it invokes the custom field updater `handleCustomFieldAddOrUpdate(payload)`.
* **Success Condition:** If the update returns successfully (meaning the target HubSpot record has now been created), the retry item is deleted from the table using `custom_field_data_id` as the primary partition key:
```javascript
await dynamodb.delete({
    TableName: process.env.CUSTOM_FIELD_RETRY_TABLE,
    Key: { custom_field_data_id },
}).promise();
```
* **Failure Condition:** If the update fails (e.g. the HubSpot target record is still missing), the item remains in the table for reprocessing in the next 5-minute cycle.

### 3.2 Concurrency & Out-of-Order Execution Prevention
When writing retry entries into DynamoDB, the integration uses a `ConditionExpression` to prevent old, delayed webhook updates from overwriting newer updates in the database:
```javascript
ConditionExpression: `attribute_not_exists(updated_at) OR :incoming > updated_at`
```
* This validates that the timestamp of the incoming retry request (`updated_at`) is newer than the timestamp of the existing record. Stale/older records generate a `ConditionalCheckFailedException` and are ignored.

---

## 4. Mapped Properties Retried by the Function

The function retries updates on the following properties when target HubSpot records become available:

### 4.1 HubSpot Account Object (`2-39098048`) Properties
| Sonar Custom Field ID | HubSpot Property Name | Mapped Value / Transformation Logic |
| :--- | :--- | :--- |
| **`28`** | `cancellation_reason` | String. Normalized to Title Case (e.g. `client request` ➔ `Client Request`). |
| **`24`** | `sales_rep` | Dropdown value. Mapped to salesperson name. |
| **`34`** | `cancellation_date` | Date string (YYYY-MM-DD). Mapped cancellation date. |
| **`35`** | `order_placed_date` | Date string (YYYY-MM-DD). Mapped order date. |
| **`45`** | `order_source` | String. Mapped sales pipeline source (e.g. `"D2D"`). |

### 4.2 HubSpot Address Object (`2-39097147`) Properties
| Sonar Custom Field ID | HubSpot Property Name | Mapped Value / Transformation Logic |
| :--- | :--- | :--- |
| **`31`** | `vetro_id` | String. Map point index string for Vetro FiberMap. |
| **`36`** | `service_group` | String. Service classification group classification. |

---
*End of Documentation*




# Technical Documentation: sonar-hubspot-integration-prod-webhookHandler

> **Component:** Sonar Software Webhook Router & Dispatcher  
> **Trigger:** HTTP POST / HTTP HEAD (API Gateway endpoint `/webhook`)  
> **Target Queues:** 7 Distinct AWS SQS Queues  
> **Classification:** Confidential  

---

## 1. Overview

The `sonar-hubspot-integration-prod-webhookHandler` serves as the central webhook gateway for all event notifications coming from Sonar Software. Its primary role is to accept events, identify the type of resource affected (e.g., account, contact, job, address), and push the raw payload to the appropriate AWS SQS queue for asynchronous processing.

By doing so, the handler prevents API Gateway timeout errors during complex sync tasks and provides an event-driven buffer layer.

---

## 2. Webhook Event Routing Architecture

```mermaid
graph TD
    A[Sonar Webhook Trigger] --> B{Request Method HEAD?}
    B -- Yes --> C[Return HTTP 200 OK - Health Check]
    B -- No --> D[Parse Event Payload]
    D --> E{Verify event property exists?}
    E -- No --> F[Return HTTP 400 Bad Request]
    E -- Yes --> G[Sort Queue Keys by Length Descending]
    G --> H[Match eventType prefix with startsWith]
    H --> I{Match Found?}
    I -- No --> J[Log Event Ignored & Return HTTP 200]
    I -- Yes --> K[Send Message via SQS Client]
    K -->|Success| L[Return HTTP 200 Success]
    K -->|Failure| M[Return HTTP 500 Internal Error]
```

---

## 3. Core Logic & Implementation

### 3.1 HEAD Request Handling (Sonar validation check)
* When Sonar validates the endpoint connection or runs a health check, it sends a `HEAD` request. The function responds immediately with `200 OK` and an empty body:
```javascript
if (event?.requestContext?.http?.method === 'HEAD' || event?.httpMethod === 'HEAD') {
  console.log('Received HEAD request: Responding with 200 OK');
  return { statusCode: 200, body: '' };
}
```

### 3.2 Payload Parsing & Validation
* The handler verifies the request body contains a JSON payload with a defined `event` type:
```javascript
const body = event.body ? JSON.parse(event.body) : null;
if (!body || !body.event) {
  return { statusCode: 400, body: JSON.stringify({ message: 'Missing "event" in payload' }) };
}
```

### 3.3 Sorted Prefix Matching (Collision Prevention)
* Since prefixes like `accountservice` contain the substring `account`, simple matching could route account services to the wrong queue. 
* To prevent this, the handler dynamically sorts the configuration keys by length (longest prefix first) before finding the match:
```javascript
const queueKey = Object.keys(QUEUE_URLS)
    .sort((a, b) => b.length - a.length)
    .find(key => eventType.startsWith(key));
```

---

## 4. Routing Queue Mapping Configuration

The function routes incoming payloads using the matching prefix keys defined below:

| Event Type Prefix Example | SQS Key | Target SQS Queue URL (Env Variable) | Purpose |
| :--- | :--- | :--- | :--- |
| `accountservice.created`<br>`accountservice.updated` | `accountservice` | `ACCOUNT_SERVICE_QUEUE_URL` | Syncs monthly subscriptions to HubSpot Deal Line Items. |
| `account.created`<br>`account.updated` | `account` | `ACCOUNT_QUEUE_URL` | Creates/updates parent HubSpot custom Accounts. |
| `contact.created`<br>`contact.updated` | `contact` | `CONTACT_QUEUE_URL` | Creates/updates native HubSpot Contacts. |
| `job.created`<br>`job.updated` | `job` | `JOB_QUEUE_URL` | Handles install appointments as HubSpot Deals. |
| `address.created`<br>`address.updated` | `address` | `ADDRESS_QUEUE_URL` | Maps physical coordinates and serviceable fields to custom Address objects. |
| `phonenumber.created`<br>`phonenumber.updated` | `phone` | `PHONE_QUEUE_URL` | Resolves contact-linked phone numbers. |
| `customfielddata.created` | `customfielddata` | `CUSTOMFIELD_QUEUE_URL` | Listens to custom fields (e.g. Sales Rep, cancellation date) and updates them. |

---

## 5. Queue Delivery Method

* **AWS SQS SDK Version:** AWS SDK for JS v3 (`@aws-sdk/client-sqs`).
* **Command:** `SendMessageCommand`
```javascript
const command = new SendMessageCommand({
  QueueUrl: queueUrl,
  MessageBody: JSON.stringify(body),
});
await sqs.send(command);
```

---
*End of Documentation*
