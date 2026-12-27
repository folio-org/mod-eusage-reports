package org.folio.eusage.reports.api;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Tuple;

/**
 * Generates JSON or CSV reports for an agreement, covering usage over time,
 * requests by date of use or publication year, and cost per use.
 */
public class UsageReports {

  /**
   * Resolve the publication format filter for a statistics request, using the report's default
   * when the caller omits it.
   */
  Format getFormat(RoutingContext ctx, Format defaultFormat) {
    String format = ctx.request().params().get("format");
    if (format == null) {
      return defaultFormat;
    }
    try {
      return Format.valueOf(format);
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("format = " + format, e);
    }
  }

  /**
   * Read the agreement, date range and filters for a usage trend request and send the report with
   * the requested content type.
   */
  Future<Void> getUseOverTime(Vertx vertx, RoutingContext ctx) {
    EusageDb db = EusageDb.instance(vertx, ctx);
    Format format = getFormat(ctx, Format.ALL);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));

    return getUseOverTime(db, format, includeOA, agreementId, accessCountPeriod,
        start, end, csv, full)
        .map(res -> {
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", csv ? "text/csv" : "application/json");
          ctx.response().end(res);
          return null;
        });
  }

  /**
   * Render usage over time as JSON or CSV, omitting title details for a summary request.
   */
  Future<String> getUseOverTime(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end, boolean csv,
      boolean full) {

    return getUseOverTime(db, format, includeOA, agreementId,
        accessCountPeriod, start, end)
        .map(json -> {
          if (!full) {
            json.remove("items");
          }
          if (!csv) {
            return json.encodePrettily();
          }
          return CsvReports.getUseOverTime2Csv(json, false, false);
        });
  }

  /**
   * Group an agreement's title requests into usage periods and record the time spent fetching and
   * aggregating the rows.
   */
  Future<JsonObject> getUseOverTime(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end) {

    Periods periods = new Periods(start, end, accessCountPeriod);
    long t1 = System.nanoTime();
    return getTitles(db, format, includeOA, agreementId, periods,
        "title, publicationDate, openAccess")
        .map(rowSet -> {
          long t2 = System.nanoTime();
          JsonObject res = UseOverTime.titlesToJsonObject(rowSet, agreementId, periods);
          long t3 = System.nanoTime();
          res.put("execution", new JsonObject()
              .put("getTitles", t2 - t1)
              .put("parseTitles", t3 - t2)
          );
          return res;
        });
  }

  /**
   * Render requests by date of use as JSON or CSV, optionally omitting the title breakdown.
   */
  Future<String> getReqsByDateOfUse(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod,
      String start, String end, String yopInterval, boolean csv, boolean full) {

    return getReqsByDateOfUse(db, format, includeOA, agreementId,
        accessCountPeriod, start, end, yopInterval)
        .map(json -> {
          if (!full) {
            json.remove("items");
          }
          if (!csv) {
            return json.encodePrettily();
          }
          return CsvReports.getUseOverTime2Csv(json, true, false);
        });
  }

  /**
   * Read the usage and publication intervals for a date-of-use request and send the resulting
   * report.
   */
  Future<Void> getReqsByDateOfUse(Vertx vertx, RoutingContext ctx) {
    EusageDb db = EusageDb.instance(vertx, ctx);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    Format format = getFormat(ctx, Format.JOURNAL);
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");
    String yopInterval = ctx.request().params().get("yopInterval");
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));

    return getReqsByDateOfUse(db, format, includeOA, agreementId,
        accessCountPeriod, start, end, yopInterval, csv, full)
        .map(res -> {
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", csv ? "text/csv" : "application/json");
          ctx.response().end(res);
          return null;
        });
  }

  /**
   * Group requests into periods of use with a breakdown by publication period to show when readers
   * accessed material of different ages.
   */
  Future<JsonObject> getReqsByDateOfUse(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end, String yopInterval) {

    Periods usePeriods = new Periods(start, end, accessCountPeriod);
    int pubPeriodsInMonths = yopInterval == null || "auto".equals(yopInterval)
        ? 12 : Periods.getPeriodInMonths(yopInterval);
    return getTitles(db, format, includeOA, agreementId, usePeriods,
        "title, publicationDate, openAccess")
        .map(rowSet -> ReqsByDateOfUse.titlesToJsonObject(rowSet, agreementId,
            usePeriods, pubPeriodsInMonths));
  }

  /**
   * Read the publication and usage intervals for a publication-year request and send the resulting
   * report.
   */
  Future<Void> getReqsByPubYear(Vertx vertx, RoutingContext ctx) {
    EusageDb db = EusageDb.instance(vertx, ctx);
    Format format = getFormat(ctx, Format.JOURNAL);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");
    String periodOfUse = ctx.request().params().get("periodOfUse");

    return getReqsByPubYear(db, format, includeOA, agreementId,
        accessCountPeriod, start, end, periodOfUse, csv, full)
        .map(res -> {
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", csv ? "text/csv" : "application/json");
          ctx.response().end(res);
          return null;
        });
  }

  /**
   * Render requests by publication year as JSON or CSV, optionally omitting the title breakdown.
   */
  Future<String> getReqsByPubYear(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end,
      String periodOfUse, boolean csv, boolean full) {

    return getReqsByPubYear(db, format, includeOA, agreementId,
        accessCountPeriod, start, end, periodOfUse)
        .map(json -> {
          if (!full) {
            json.remove("items");
          }
          if (!csv) {
            return json.encodePrettily();
          }
          return CsvReports.getUseOverTime2Csv(json, false, true);
        });
  }

  /**
   * Group requests by publication period with a breakdown by date of use to show which years of
   * content readers accessed.
   */
  Future<JsonObject> getReqsByPubYear(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end, String periodOfUse) {

    Periods usePeriods = new Periods(start, end, periodOfUse);
    int pubPeriodsInMonths = accessCountPeriod == null || "auto".equals(accessCountPeriod)
        ? 12 : Periods.getPeriodInMonths(accessCountPeriod);

    return getTitles(db, format, includeOA, agreementId, usePeriods,
        "title, usageDateRange, openAccess")
        .map(rowSet -> ReqsByPubYear.titlesToJsonObject(rowSet, agreementId,
            usePeriods, pubPeriodsInMonths));
  }

  /**
   * Select titles covered directly or through packages, including titles without usage. Add
   * matching usage in the requested periods and order the rows for the calling report.
   */
  static Future<RowSet<Row>> getTitles(EusageDb db, Format format, boolean includeOA,
                                       String agreementId, Periods usePeriods, String orderBy) {

    String sql = "SELECT " + db.matchingTable() + ".kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " NULL AS counterRelease, NULL AS accessType, NULL AS usageId,"
        + " NULL AS publicationDate, NULL AS usageDateRange,"
        + " NULL AS uniqueAccessCount, NULL AS totalAccessCount, TRUE AS openAccess"
        + " FROM " + db.subscriptionCostsTable()
        + " LEFT JOIN " + db.packageMembershipTable() + " USING (kbPackageId)"
        + " JOIN " + db.matchingTable() + " ON"
        + " " + db.matchingTable() + ".kbTitleId = " + db.subscriptionCostsTable() + ".kbTitleId OR"
        + " " + db.matchingTable() + ".kbTitleId = " + db.packageMembershipTable() + ".kbTitleId"
        + " WHERE agreementId = $1"
        + format.filter()
        + " UNION "
        + "SELECT " + db.matchingTable() + ".kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " counterRelease, accessType, " + db.usageTable() + ".id AS usageId,"
        + " publicationDate, usageDateRange, uniqueAccessCount, totalAccessCount, openAccess"
        + " FROM " + db.subscriptionCostsTable()
        + " LEFT JOIN " + db.packageMembershipTable() + " USING (kbPackageId)"
        + " JOIN " + db.matchingTable() + " ON"
        + " " + db.matchingTable() + ".kbTitleId = " + db.subscriptionCostsTable() + ".kbTitleId OR"
        + " " + db.matchingTable() + ".kbTitleId = " + db.packageMembershipTable() + ".kbTitleId"
        + " JOIN " + db.usageTable() + " ON titleEntryId = " + db.matchingTable() + ".id"
        + " WHERE agreementId = $1"
        + format.filter()
        + "   AND daterange($2, $3) @> lower(usageDateRange)"
        +  (includeOA ? "" : " AND NOT openAccess")
        + " ORDER BY " + orderBy;

    return db.execute(sql, Tuple.of(agreementId, usePeriods.startDate, usePeriods.endDate));
  }

  /**
   * Combine subscribed titles and their costs with eligible usage for the requested periods,
   * retaining subscriptions with no matching requests.
   */
  static Future<RowSet<Row>> getTitlesCost(EusageDb db, Format format, boolean includeOA,
                                           String agreementId, Periods usePeriods) {

    String sql = "SELECT "
        + " " + db.matchingTable() + ".kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " NULL AS counterRelease, NULL AS accessType, NULL AS usageId,"
        + " NULL AS publicationDate, NULL AS usageDateRange,"
        + " NULL AS uniqueAccessCount, NULL AS totalAccessCount, TRUE AS openAccess,"
        + " orderType, poLineNumber, invoiceNumbers,"
        + " fiscalYearRange, subscriptionDateRange,"
        + " encumberedCost, invoicedCost"
        + " FROM " + db.subscriptionCostsView() + " AS subscription_costs"
        + " LEFT JOIN " + db.packageMembershipTable() + " USING (kbPackageId)"
        + " JOIN " + db.matchingTable() + " ON"
        + " " + db.matchingTable() + ".kbTitleId = subscription_costs.kbTitleId OR"
        + " " + db.matchingTable() + ".kbTitleId = " + db.packageMembershipTable() + ".kbTitleId"
        + " WHERE agreementId = $1"
        + format.filter()
        + " UNION"
        + " SELECT "
        + " " + db.matchingTable() + ".kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " counterRelease, accessType, " + db.usageTable() + ".id AS usageId,"
        + " publicationDate, usageDateRange, uniqueAccessCount, totalAccessCount, openAccess,"
        + " orderType, poLineNumber, invoiceNumbers,"
        + " fiscalYearRange, subscriptionDateRange,"
        + " encumberedCost, invoicedCost"
        + " FROM " + db.subscriptionCostsView() + " AS subscription_costs "
        + " LEFT JOIN " + db.packageMembershipTable() + " USING (kbPackageId)"
        + " JOIN " + db.matchingTable() + " ON"
        + " " + db.matchingTable() + ".kbTitleId = subscription_costs.kbTitleId OR"
        + " " + db.matchingTable() + ".kbTitleId = " + db.packageMembershipTable() + ".kbTitleId"
        + " JOIN " + db.usageTable() + " ON titleEntryId = " + db.matchingTable() + ".id"
        + " WHERE agreementId = $1"
        + format.filter()
        + "   AND daterange($2, $3) @> lower(usageDateRange)"
        +  (includeOA ? "" : " AND NOT openAccess");

    return db.execute(sql + " ORDER BY title, publicationDate, openAccess, usageDateRange",
        Tuple.of(agreementId, usePeriods.startDate, usePeriods.endDate));
  }

  /**
   * Calculate cost per use from the agreement's subscription costs and request counts for the
   * selected reporting periods.
   */
  Future<JsonObject> costPerUse(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end) {

    Periods periods = new Periods(start, end, accessCountPeriod);
    long t1 = System.nanoTime();
    return getTitlesCost(db, format, includeOA, agreementId, periods)
        .map(rowSet -> {
          long t2 = System.nanoTime();
          JsonObject res = CostPerUse.titlesToJsonObject(rowSet, periods);
          long t3 = System.nanoTime();
          res.put("execution", new JsonObject()
              .put("getTitles", t2 - t1)
              .put("parseTitles", t3 - t2)
          );
          return res;
        });
  }

  /**
   * Render cost per use as JSON or CSV, omitting individual items when only the summary is
   * requested.
   */
  Future<String> getCostPerUse(EusageDb db, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end,
      boolean csv, boolean full) {

    return costPerUse(db, format, includeOA, agreementId, accessCountPeriod, start, end)
        .map(json -> {
          if (!full) {
            json.remove("items");
          }
          if (!csv) {
            return json.encodePrettily();
          }
          return CsvReports.getCostPerUse2Csv(json);
        });
  }

  /**
   * Apply the requested agreement, periods and usage filters and send the cost-per-use report in
   * the selected format.
   */
  Future<Void> getCostPerUse(Vertx vertx, RoutingContext ctx) {
    EusageDb db = EusageDb.instance(vertx, ctx);
    Format format = getFormat(ctx, Format.ALL);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");

    return getCostPerUse(db, format, includeOA, agreementId, accessCountPeriod,
        start, end, csv, full)
        .map(res -> {
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", csv ? "text/csv" : "application/json");
          ctx.response().end(res);
          return null;
        });
  }

}
