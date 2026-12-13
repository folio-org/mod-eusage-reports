package org.folio.eusage.reports.api;

enum Format {
  ALL(""),
  JOURNAL(" AND publicationType IN ('serial', 'journal') "),
  BOOK(" AND publicationType IN ('monograph', 'book') "),
  DATABASE(" AND publicationType = 'database' ");

  private final String filter;

  Format(String filter) {
    this.filter = filter;
  }

  String filter() {
    return filter;
  }
}
