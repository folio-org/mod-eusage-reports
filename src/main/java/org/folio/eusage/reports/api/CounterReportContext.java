package org.folio.eusage.reports.api;

import io.vertx.ext.web.RoutingContext;
import io.vertx.sqlclient.Tuple;
import java.util.HashMap;
import java.util.Map;

public class CounterReportContext {
  Map<String, Tuple> entries = new HashMap<>();

  final RoutingContext ctx;

  final DatabaseSchema db;

  CounterReportContext(RoutingContext ctx, DatabaseSchema db) {
    this.ctx = ctx;
    this.db = db;
  }

  void addErmTitle(String type, String identifier, Tuple value) {
    entries.put(type + "-" + identifier, value);
  }

  boolean containsErmTitle(String type, String identifier) {
    return entries.containsKey(type + "-" + identifier);
  }

  Tuple getErmTitle(String type, String identifier) {
    return entries.get(type + "-" + identifier);
  }
}
