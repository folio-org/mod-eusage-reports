package org.folio.eusage.reports.api;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.parsetools.JsonEventType;
import io.vertx.core.parsetools.JsonParser;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.codec.BodyCodec;
import io.vertx.ext.web.openapi.router.RouterBuilder;
import io.vertx.openapi.validation.RequestParameter;
import io.vertx.openapi.validation.ValidatedRequest;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.okapi.common.XOkapiHeaders;

import static org.folio.eusage.reports.api.EusageReportsApi.stringOrNull;

public class CounterReports50 {

  EusageReportsApi api;
  private static final Logger log = LogManager.getLogger(CounterReports50.class);


  public CounterReports50(EusageReportsApi api) {
    this.api = api;
  }
  /**
   * Import COUNTER titles and usage for one report, one provider or all providers.
   * @see <a
   * href="https://www.projectcounter.org/code-of-practice-five-sections/3-0-technical-specifications/">
   * Counter reports specification</a>
   * @param vertx Vertx. context.
   * @param ctx Routing Context
   * @return Result with True if found; False if counter report not found.
   */
  Future<Boolean> populateCounterReportTitles(Vertx vertx, RoutingContext ctx) {
    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String, RequestParameter> headers = validatedRequest.getHeaders();
    final String okapiUrl = stringOrNull(headers.get(XOkapiHeaders.URL));
    final String id = validatedRequest.getBody().getJsonObject().getString("counterReportId");
    final String providerId = validatedRequest.getBody().getJsonObject().getString("providerId");

    if (okapiUrl == null) {
      return Future.failedFuture("Missing " + XOkapiHeaders.URL);
    }
    return populateCounterReportTitles(
        new CounterReportContext(ctx, EusageDb.instance(vertx, ctx)),
        id, providerId,0);
  }

  /**
   * Stream a single COUNTER report by ID or page through the selected provider's reports,
   * including all providers when no filter is supplied. Wait for the page's writes before fetching
   * the next page.
   */
  private Future<Boolean> populateCounterReportTitles(CounterReportContext context, String id,
                                                      String providerId, int offset) {

    Promise<Void> promise = Promise.promise();
    String parms = "";
    if (providerId != null) {
      parms = "&query=providerId%3D%3D" + providerId;
    }
    final int limit = 1;
    final String uri = "/counter-reports" + (id != null ? "/" + id
        : "?limit=" + limit + "&offset=" + offset + parms);
    JsonParser parser = JsonParser.newParser();
    List<Future<Void>> futures = new ArrayList<>();
    AtomicInteger pathSize = new AtomicInteger(id != null ? 1 : 0);
    AtomicInteger totalRecords = new AtomicInteger(0);
    return context.db.getOrMakeConnection().compose(con -> {
      populateCounterReportHandle(context, parser, futures, pathSize, totalRecords, con);
      parser.exceptionHandler(x -> {
        log.error("GET {} returned bad JSON: {}", uri, x.getMessage(), x);
        promise.tryFail("GET " + uri + " returned bad JSON: " + x.getMessage());
      });
      parser.endHandler(e ->
          Future.all(futures)
              .onComplete(x -> promise.handle(x.mapEmpty()))
      );
      return api.getRequest(context.ctx, uri)
          .as(BodyCodec.jsonStream(parser))
          .send()
          .compose(res -> {
            if (res.statusCode() == 404) {
              return Future.succeededFuture(false);
            }
            if (res.statusCode() != 200) {
              return Future.failedFuture("GET " + uri + " returned status code "
                  + res.statusCode());
            }
            return promise.future().map(true);
          })
          .eventually(con::close)
          .compose(res -> {
            if (offset + limit >= totalRecords.get()) {
              return Future.succeededFuture(res);
            }
            return populateCounterReportTitles(context, id, providerId, offset + limit);
          });
    });
  }

  /**
   * Configure the streaming parser to track report and provider IDs, schedule removal of previous
   * usage and collect pending writes for each report item.
   */
  private void populateCounterReportHandle(
      CounterReportContext context, JsonParser parser,
      List<Future<Void>> futures, AtomicInteger pathSize,
      AtomicInteger totalRecords, SqlConnection con) {
    AtomicBoolean objectMode = new AtomicBoolean(false);
    JsonObject reportObj = new JsonObject();
    parser.handler(event -> {
      log.debug("event type={}", () -> event.type().name());
      JsonEventType type = event.type();
      if (JsonEventType.END_OBJECT.equals(type)) {
        pathSize.decrementAndGet();
        objectMode.set(false);
        parser.objectEventMode();
      }
      if (JsonEventType.START_OBJECT.equals(type)) {
        pathSize.incrementAndGet();
      }
      if (objectMode.get() && event.isObject()) {
        reportObj.put("reportItem", event.objectValue());
        log.debug("Object value {}", reportObj::encodePrettily);
        futures.add(handleReport(context.db, con, context.ctx, reportObj, context));
      } else {
        String f = event.fieldName();
        log.debug("Field = {} pathSize={}", f, pathSize.get());
        if (pathSize.get() == 1 && "totalRecords".equals(f)) {
          totalRecords.set(event.integerValue());
        }
        if (pathSize.get() == 2) { // if inside each top-level of each report
          if ("id".equals(f)) {
            reportObj.put("id", event.stringValue());
            futures.add(
                clearTdEntry(context.db, con, UUID.fromString(reportObj.getString("id")))
            );
          }
          if ("providerId".equals(f)) {
            reportObj.put(f, event.stringValue());
          }
        }
        if ("reportItems".equals(f) || "Report_Items".equals(f)) {
          objectMode.set(true);
          parser.objectValueMode();
        }
      }
    });
  }

  /**
   * Process one COUNTER item with a title. Resolve its local title entry and store total and
   * unique requests with the usage period, publication date and open access flag.
   */
  Future<Void> handleReport(EusageDb db, SqlConnection con, RoutingContext ctx,
                            JsonObject jsonObject, CounterReportContext context) {

    final UUID counterReportId = UUID.fromString(jsonObject.getString("id"));
    final UUID providerId = UUID.fromString(jsonObject.getString("providerId"));
    final JsonObject reportItem = jsonObject.getJsonObject("reportItem");
    final String counterReportTitle = reportItem.getString(altKey(reportItem,
        "itemName", "Title"));
    if (counterReportTitle == null) {
      return Future.succeededFuture();
    }
    final String yopString = reportItem.getString("YOP");
    final String accessType = reportItem.getString("Access_Type");
    final String usageDateRange = getUsageDate(reportItem);
    final JsonObject identifiers = getIssnIdentifiers(reportItem);
    final String onlineIssn = identifiers.getString("onlineISSN");
    final String printIssn = identifiers.getString("printISSN");
    final String isbn = identifiers.getString("ISBN");
    final String doi = identifiers.getString("DOI");
    String publicationDate = identifiers.getString("Publication_Date");

    // YOP "0001": unknown, "9999": not yet known.. Also "1" seen ..
    int yop = yopString == null ? 1 : Integer.parseInt(yopString);
    final LocalDate pubdate =
        publicationDate != null ? LocalDate.parse(publicationDate)
            : yop != 1 && yop != 9999 ? LocalDate.of(yop, 1, 1)
            : null;

    log.debug("handleReport title={} match={}", counterReportTitle, onlineIssn);
    final int totalAccessCount = getTotalCount(reportItem, "Total_Item_Requests");
    final int uniqueAccessCount = getTotalCount(reportItem, "Unique_Item_Requests");
    final boolean openAccess = "OA_Gold".equals(accessType);
    return upsertTitleEntryCounterReport(db, con, ctx, context,
        counterReportTitle, printIssn, onlineIssn, isbn, doi)
        .compose(titleEntryId -> insertTdEntry(db, con, titleEntryId, counterReportId,
            counterReportTitle, providerId, pubdate, usageDateRange,
            uniqueAccessCount, totalAccessCount, openAccess));
  }

  /**
   * Convert the first available performance period to an inclusive database date range for
   * grouping requests by date of use.
   */
  static String getUsageDate(JsonObject reportItem) {
    JsonArray itemPerformances = reportItem.getJsonArray(altKey(reportItem,
        "itemPerformance", "Performance"));
    for (int i = 0; i < itemPerformances.size(); i++) {
      JsonObject itemPerformance = itemPerformances.getJsonObject(i);
      if (itemPerformance != null) {
        JsonObject period = itemPerformance.getJsonObject(
            altKey(itemPerformance, "period", "Period"));
        return "[" + period.getString(altKey(period, "begin", "Begin_Date"))
            + "," + period.getString(altKey(period, "end", "End_Date")) + "]";
      }
    }
    return null;
  }

  /**
   * Extract title identifiers for knowledge base matching and any publication date supplied
   * alongside them for publication-year reporting.
   */
  static JsonObject getIssnIdentifiers(JsonObject reportItem) {
    JsonArray itemIdentifiers = reportItem.getJsonArray(altKey(reportItem,
        "itemIdentifier", "Item_ID"));
    JsonObject ret = new JsonObject();
    for (int k = 0; k < itemIdentifiers.size(); k++) {
      JsonObject itemIdentifier = itemIdentifiers.getJsonObject(k);
      if (itemIdentifier != null) {
        String type = itemIdentifier.getString(altKey(itemIdentifier, "type", "Type"));
        String value = itemIdentifier.getString(altKey(itemIdentifier, "value", "Value"));
        if ("ONLINE_ISSN".equals(type) || "Online_ISSN".equals(type)) {
          ret.put("onlineISSN", value);
        }
        if ("PRINT_ISSN".equals(type) || "Print_ISSN".equals(type)) {
          ret.put("printISSN", value);
        }
        if ("ISBN".equals(type)) {
          ret.put("ISBN", value);
        }
        if ("DOI".equals(type)) {
          ret.put("DOI", value);
        }
        if ("Publication_Date".equals(type)) {
          ret.put(type, value);
        }
      }
    }
    return ret;
  }

  /**
   * Sum instances of the requested COUNTER metric across a report item's performance periods.
   */
  static int getTotalCount(JsonObject reportItem, String type) {
    int count = 0;
    JsonArray itemPerformances = reportItem.getJsonArray(altKey(reportItem,
        "itemPerformance", "Performance"));
    for (int i = 0; i < itemPerformances.size(); i++) {
      JsonObject itemPerformance = itemPerformances.getJsonObject(i);
      if (itemPerformance != null) {
        JsonArray instances = itemPerformance.getJsonArray(altKey(itemPerformance,
            "instance", "Instance"));
        for (int j = 0; j < instances.size(); j++) {
          JsonObject instance = instances.getJsonObject(j);
          if (instance != null) {
            String foundType = instance.getString("Metric_Type");
            if (type.equals(foundType)) {
              count += instance.getInteger(altKey(instance, "count", "Count"));
            }
          }
        }
      }
    }
    return count;
  }

  /**
   * Select the first field name present in a COUNTER object to handle release-specific spellings.
   * Fall back to the first candidate when none is present.
   */
  static String altKey(JsonObject jsonObject, String... keys) {
    for (String key : keys) {
      if (jsonObject.containsKey(key)) {
        return key;
      }
    }
    return keys[0];
  }

  /**
   * Delete a report's previous usage observations before reimporting it, retaining the shared
   * title entries and their matches.
   */
  static Future<Void> clearTdEntry(EusageDb db, SqlConnection con, UUID counterReportId) {
    return con.preparedQuery("DELETE FROM " + db.titleDataTable()
            + " WHERE counterReportId = $1")
        .execute(Tuple.of(counterReportId))
        .mapEmpty();
  }

  /**
   * Store one title's usage counts, dates and access classification with the source report and
   * provider for later aggregation.
   */
  static Future<Void> insertTdEntry(EusageDb db, SqlConnection con, UUID titleEntryId,
                                    UUID counterReportId, String counterReportTitle,
                                    UUID providerId, LocalDate publicationDate,
                                    String usageDateRange,
                                    int uniqueAccessCount, int totalAccessCount, boolean openAccess) {
    return con.preparedQuery("INSERT INTO " + db.titleDataTable()
            + "(id, titleEntryId,"
            + " counterReportId, counterReportTitle, providerId,"
            + " publicationDate, usageDateRange,"
            + " uniqueAccessCount, totalAccessCount, openAccess)"
            + " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)")
        .execute(Tuple.of(UUID.randomUUID(), titleEntryId,
            counterReportId, counterReportTitle, providerId,
            publicationDate, usageDateRange,
            uniqueAccessCount, totalAccessCount, openAccess))
        .mapEmpty();
  }

  /**
   * Find or create the local title that will own a COUNTER usage record. Preserve existing links
   * and manual decisions, otherwise try matching by online ISSN, print ISSN or ISBN in that order
   * of preference.
   */
  Future<UUID> upsertTitleEntryCounterReport(EusageDb db, SqlConnection con,
                                             RoutingContext ctx, CounterReportContext context, String counterReportTitle,
                                             String printIssn, String onlineIssn, String isbn, String doi) {

    return con.preparedQuery("SELECT * FROM " + db.titleEntriesTable()
            + " WHERE counterReportTitle = $1")
        .execute(Tuple.of(counterReportTitle))
        .compose(res1 -> {
          String identifier = null;
          String type = null;
          if (onlineIssn != null) {
            identifier = onlineIssn;
            type = "issn";
          } else if (printIssn != null) {
            identifier = printIssn;
            type = "issn";
          } else if (isbn != null) {
            identifier = isbn;
            type = "isbn";
          }
          if (res1.iterator().hasNext()) {
            Row row = res1.iterator().next();
            UUID id = row.getUUID("id");
            Boolean kbManualMatch = row.getBoolean("kbmanualmatch");
            if (row.getUUID("kbtitleid") != null || Boolean.TRUE.equals(kbManualMatch)) {
              return Future.succeededFuture(id);
            }
            return ermTitleLookup2(ctx, identifier, type, context).compose(erm -> {
              if (erm == null) {
                return Future.succeededFuture(id);
              }
              UUID kbTitleId = erm.getUUID(0);
              String kbTitleName = erm.getString(1);
              String publicationType = erm.getString(2);
              return con.preparedQuery("UPDATE " + db.titleEntriesTable()
                      + " SET"
                      + " kbTitleName = $2,"
                      + " kbTitleId = $3,"
                      + " publicationType = $4"
                      + " WHERE id = $1")
                  .execute(Tuple.of(id, kbTitleName, kbTitleId, publicationType)).map(id);
            });
          }
          return ermTitleLookup2(ctx, identifier, type, context).compose(erm -> {
            UUID kbTitleId = erm != null ? erm.getUUID(0) : null;
            String kbTitleName = erm != null ? erm.getString(1) : null;
            String publicationType = erm != null ? erm.getString(2) : null;

            return updateTitleEntryByKbTitle(db, con, kbTitleId,
                counterReportTitle, printIssn, onlineIssn, isbn, doi, publicationType)
                .compose(id -> {
                  if (id != null) {
                    return Future.succeededFuture(id);
                  }
                  return con.preparedQuery(" INSERT INTO " + db.titleEntriesTable()
                          + "(id, counterReportTitle,"
                          + " kbTitleName, kbTitleId,"
                          + " kbManualMatch, printISSN, onlineISSN, ISBN, DOI, publicationType)"
                          + " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
                          + " ON CONFLICT (counterReportTitle) DO NOTHING")
                      .execute(Tuple.of(UUID.randomUUID(), counterReportTitle,
                          kbTitleName, kbTitleId,
                          false, printIssn, onlineIssn, isbn, doi, publicationType))
                      .compose(x ->
                          con.preparedQuery("SELECT id FROM " + db.titleEntriesTable()
                                  + " WHERE counterReportTitle = $1")
                              .execute(Tuple.of(counterReportTitle))
                              .map(res2 -> res2.iterator().next().getUUID("id")));
                });
          });
        });
  }
  /**
   * Attach COUNTER metadata to a local title already identified by its knowledge base ID. Return
   * its local ID or {@code null} if no entry can be reused.
   */
  Future<UUID> updateTitleEntryByKbTitle(EusageDb db, SqlConnection con, UUID kbTitleId,
                                         String counterReportTitle, String printIssn, String onlineIssn, String isbn, String doi,
                                         String publicationType) {

    if (kbTitleId == null) {
      return Future.succeededFuture(null);
    }
    return con.preparedQuery("SELECT id FROM " + db.titleEntriesTable()
            + " WHERE kbTitleId = $1")
        .execute(Tuple.of(kbTitleId)).compose(res -> {
          if (!res.iterator().hasNext()) {
            return Future.succeededFuture(null);
          }
          Row row = res.iterator().next();
          UUID id = row.getUUID("id");
          return con.preparedQuery("UPDATE " + db.titleEntriesTable()
                  + " SET"
                  + " counterReportTitle = $2,"
                  + " printISSN = $3,"
                  + " onlineISSN = $4,"
                  + " ISBN = $5,"
                  + " DOI = $6,"
                  + " publicationType = $7"
                  + " WHERE id = $1")
              .execute(Tuple.of(id, counterReportTitle, printIssn, onlineIssn, isbn, doi,
                  publicationType))
              .map(id);
        });
  }

  /**
   * Reuse identifier matches during a COUNTER import. If the original lookup misses, retry without
   * hyphens before caching the result.
   */
  Future<Tuple> ermTitleLookup2(RoutingContext ctx, String identifier, String type,
                                CounterReportContext context) {
    if (identifier == null) {
      return Future.succeededFuture();
    }
    if (context.containsErmTitle(type, identifier)) {
      return Future.succeededFuture(context.getErmTitle(type, identifier));
    }
    // some titles do not have hyphen in identifier, so try that as well
    String identifierNoHyphen = identifier.replace("-", "");
    return ermTitleLookup(ctx, identifier, type)
        .compose(x -> x != null || identifierNoHyphen.equals(identifier)
            ? Future.succeededFuture(x)
            : ermTitleLookup(ctx, identifierNoHyphen, type)
        )
        .map(t -> {
          // context the result including null : not found.
          context.addErmTitle(type, identifier, t);
          return t;
        });
  }

  /**
   * Search ERM by identifier and type for a COUNTER title. Return the first match or {@code null}
   * if there is none.
   */
  Future<Tuple> ermTitleLookup(RoutingContext ctx, String identifier, String type) {
    // assuming identifier only has unreserved characters
    // what if there's more than one hit?
    String uri = "/erm/titles?"
        + "filters=(identifiers.identifier.ns.value%3D%3D" + type
        + "%26%26identifiers.identifier.value%3D%3D" + identifier + ")";
    return api.getRequestSend(ctx, uri)
        .map(res -> {
          JsonArray ar = res.bodyAsJsonArray();
          return ar.isEmpty() ? null : AgreementLines.parseErmTitle(ar.getJsonObject(0));
        });
  }
}
