# mod-eusage-reports

Copyright (C) 2021-2026 The Open Library Foundation

This software is distributed under the terms of the Apache License,
Version 2.0. See the file "[LICENSE](LICENSE)" for more information.

## Introduction

[mod-eusage-reports](https://github.com/folio-org/mod-eusage-reports)
is a backend module for parsing and storing relationships between COUNTER
report lines and KB items, and for storing access statistics (access numbers
and cost) for specific periods.

## Additional information

### Issue tracker

See project [MODEUR](https://issues.folio.org/browse/MODEUR)
at the [FOLIO issue tracker](https://dev.folio.org/guidelines/issue-tracker).

### Code of Conduct

Refer to the Wiki [FOLIO Code of Conduct](https://wiki.folio.org/display/COMMUNITY/FOLIO+Code+of+Conduct).

### ModuleDescriptor

See the [ModuleDescriptor](descriptors/ModuleDescriptor-template.json)
for the interfaces that this module requires and provides, the permissions,
and the additional module metadata.

### API documentation

API descriptions:
 * [OpenAPI](src/main/resources/openapi/eusage-reports-1.0.yaml)
 
Generated [API documentation](https://dev.folio.org/reference/api/#mod-eusage-reports).

### Code analysis

[SonarQube analysis](https://sonarcloud.io/dashboard?id=org.folio%3Amod-eusage-reports).

### Download and configuration

The built artifacts for this module are available.
See [configuration](https://dev.folio.org/download/artifacts) for repository access,
and the [Docker image](https://hub.docker.com/r/folioorg/mod-eusage-reports/).

## mod-eusage-reports database

A tenant has five PostgreSQL tables. The diagram shows the logical relationships used by the application. PostgreSQL enforces the primary keys (PK) and unique constraint (UK). The schema declares no foreign keys.

```mermaid
erDiagram
    title_entries |o..o{ title_data : "id to titleEntryId"
    agreement_entries }o..o{ title_entries : "direct via kbTitleId"
    agreement_entries }o..o{ package_entries : "via kbPackageId"
    package_entries }o..o{ title_entries : "via kbTitleId"
    status |o..o{ agreement_entries : "id to agreementId"

    title_entries {
        uuid id PK
        text counterReportTitle UK
        text kbTitleName
        uuid kbTitleId
        boolean kbManualMatch
        text printISSN
        text onlineISSN
        text ISBN
        text DOI
        text publicationType
    }
    title_data {
        uuid id PK
        uuid titleEntryId
        uuid counterReportId
        text counterReportTitle
        uuid providerId
        date publicationDate
        daterange usageDateRange
        integer uniqueAccessCount
        integer totalAccessCount
        boolean openAccess "NOT NULL"
        text counterRelease
        text accessType
        text accessMethod
        text dataType
    }
    package_entries {
        uuid kbPackageId
        text kbPackageName
        uuid kbTitleId
    }
    agreement_entries {
        uuid id PK
        uuid kbTitleId
        uuid kbPackageId
        text type
        uuid agreementId
        uuid agreementLineId
        uuid poLineId
        numeric encumberedCost "precision 20, scale 8"
        numeric invoicedCost "precision 20, scale 8"
        daterange fiscalYearRange
        daterange subscriptionDateRange
        daterange coverageDateRanges
        text orderType
        text invoiceNumber
        text poLineNumber
    }
    status {
        uuid id PK "agreement ID"
        json status
    }
```

### How reports connect subscriptions to usage

1. An agreement line covers a title directly through `kbTitleId` or a package through `kbPackageId`. Each row in `package_entries` identifies a member title.
2. Both paths lead to `title_entries` through the knowledge base title ID. Several COUNTER titles can match the same knowledge base title. The shared knowledge base IDs on these paths are not unique, so the diagram allows multiple matching rows on either side.
3. The local `title_entries.id` links to usage observations through `title_data.titleEntryId`. This lets a manual match change which subscription receives the usage without rewriting the observations.

The `status` table tracks agreement imports independently. Its primary key is the agreement ID shared by the agreement's reporting rows.

### Optional COUNTER metadata

Tenant installation and upgrades add four nullable text columns to `title_data`.
Each object in the `data` array returned by `GET /eusage-reports/title-data` includes
only the metadata fields that have stored values.

| Field | Meaning | Example |
| --- | --- | --- |
| `counterRelease` | COUNTER release of the source report | `"5.1"` |
| `accessType` | Access classification of the usage | `"Controlled"` |
| `accessMethod` | Method used to access the resource | `"Regular"` |
| `dataType` | COUNTER classification of the resource | `"Journal"` |

The migration leaves existing observations unchanged. The current importer leaves
these columns empty, so clients should expect the fields to be absent. The
existing `openAccess` field continues to control filtering. Aggregated reports
and CSV exports are unchanged.

### Cost reporting

The tenant also has a view, `aggregated_subscription_costs`, derived from `agreement_entries`. It selects distinct cost records, groups them by agreement, line, resource, type, coverage, order type and subscription start year, and sums invoiced and encumbered costs.

See [EusageDb.initialise](src/main/java/org/folio/eusage/reports/api/EusageDb.java) for the schema,
[UsageReports](src/main/java/org/folio/eusage/reports/api/UsageReports.java) for the joins and
[AgreementLines.populateStatus](src/main/java/org/folio/eusage/reports/api/AgreementLines.java) for the agreement ID used as the status key.
PostgreSQL folds the unquoted column names in the diagram to lowercase.

