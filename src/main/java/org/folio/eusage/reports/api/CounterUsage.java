package org.folio.eusage.reports.api;

import java.time.LocalDate;

/** One title usage observation, independent of the source report's JSON structure. */
record CounterUsage(
    String release,
    String title,
    String printIssn,
    String onlineIssn,
    String isbn,
    String doi,
    LocalDate publicationDate,
    String usageDateRange,
    String accessType,
    String accessMethod,
    String dataType,
    int totalItemRequests,
    int uniqueItemRequests) {
}
