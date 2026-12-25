package org.folio.eusage.reports.api;

import static org.folio.eusage.reports.api.EusageReportsApi.stringOrNull;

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
import io.vertx.sqlclient.Tuple;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.okapi.common.XOkapiHeaders;

/**
 * Imports title usage from COUNTER 4/5 reports and matches titles to knowledge base
 * records using their identifiers.
 */
public class CounterReports {

  private final EusageReportsApi api;
  private final ErmTitles ermTitles;
  private RoutingContext routingContext;
  private EusageDb db;

  private static final Logger log = LogManager.getLogger(CounterReports.class);

  public CounterReports(EusageReportsApi api) {
    this.api = api; // for calling request method in EusageReportsApi
    ermTitles = new ErmTitles();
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
    routingContext = ctx;
    db = EusageDb.instance(vertx, ctx);
    return populateCounterReportTitles(id, providerId,0);
  }

  /**
   * Stream a single COUNTER report by ID or page through the selected provider's reports,
   * including all providers when no filter is supplied. Wait for the page's writes before fetching
   * the next page.
   */
  private Future<Boolean> populateCounterReportTitles(String id, String providerId, int offset) {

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
    return db.getOrMakeConnection().compose(na -> {
      populateCounterReportHandle(parser, futures, pathSize, totalRecords);
      parser.exceptionHandler(x -> {
        log.error("GET {} returned bad JSON: {}", uri, x.getMessage(), x);
        promise.tryFail("GET " + uri + " returned bad JSON: " + x.getMessage());
      });
      parser.endHandler(e ->
          Future.join(futures)
              .onComplete(x -> promise.handle(x.mapEmpty()))
      );
      return api.getRequest(routingContext, uri)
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
          });
    })
    .eventually(() -> Future.join(futures).eventually(db::closeConnection))
    .compose(res -> {
      if (offset + limit >= totalRecords.get()) {
        return Future.succeededFuture(res);
      }
      return populateCounterReportTitles(id, providerId, offset + limit);
    });
  }

  /**
   * Configure the streaming parser to track report and provider IDs, schedule removal of previous
   * usage and collect pending writes for each report item.
   */
  private void populateCounterReportHandle(JsonParser parser,
      List<Future<Void>> futures, AtomicInteger pathSize,
      AtomicInteger totalRecords) {
    AtomicBoolean objectMode = new AtomicBoolean(false);
    JsonObject counterReportItem = new JsonObject();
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
        counterReportItem.put("reportItem", event.objectValue());
        log.info("counter item {}", counterReportItem::encodePrettily);
        futures.add(handleReport(counterReportItem));
      } else {
        String f = event.fieldName();
        log.debug("Field = {} pathSize={}", f, pathSize.get());
        if (pathSize.get() == 1 && "totalRecords".equals(f)) {
          totalRecords.set(event.integerValue());
        }
        if (pathSize.get() == 2) { // if inside each top-level of each report
          if ("id".equals(f)) {
            counterReportItem.put("id", event.stringValue());
            futures.add(
                clearUsageReport(db, UUID.fromString(counterReportItem.getString("id")))
            );
          }
          if ("providerId".equals(f) || "release".equals(f)) {
            counterReportItem.put(f, event.stringValue());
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
   * Process a single COUNTER report item form the reportItems (R4) or Report_Items (R5) array.
   * Resolve its local title entry and store the associated usage observation.
   */
  private Future<Void> handleReport(JsonObject counterReportItem) {

    final UUID counterReportId = UUID.fromString(counterReportItem.getString("id"));
    final UUID providerId = UUID.fromString(counterReportItem.getString("providerId"));
    final String version = counterReportItem.getString("release");
    List<CounterUsage> usages;
    if ("4".equals(version) || "5".equals(version)) {
      usages = CounterReport45Parser.parseUsage(counterReportItem.getString("release"),
          counterReportItem.getJsonObject("reportItem"));
    } else if ("5.1".equals(version)) {
      log.error("COUNTER version 5.1 is not yet supported by this module.");
      return Future.succeededFuture();
    } else {
      log.error("Unsupported COUNTER version [{}]", version);
      return Future.succeededFuture();
    }

    if (usages == null || usages.isEmpty()) {
      return Future.succeededFuture();
    }

    return persistKbTitleCounterTitleMatch(usages.getFirst())
      .compose(titleEntryId -> {
        List<Future<Void>> inserts = new ArrayList<>();
        for (CounterUsage usage : usages) {
          log.info("handleReport release={} title={} match={}",
              usage.release(), usage.title(), usage.onlineIssn());
          inserts.add(persistUsageReport(titleEntryId, counterReportId,
              providerId, usage));
        }
        return Future.join(inserts).mapEmpty();
      });
  }

  /**
   * Delete a report's previous usage observations before reimporting it, retaining the shared
   * title entries and their matches.
   */
  private Future<Void> clearUsageReport(EusageDb db, UUID counterReportId) {
    return db.connection().preparedQuery("DELETE FROM " + db.usageTable()
            + " WHERE counterReportId = $1")
        .execute(Tuple.of(counterReportId))
        .mapEmpty();
  }

  /**
   * Store one title's usage counts, dates and access classification with the source report and
   * provider for later aggregation.
   */
  private Future<Void> persistUsageReport(UUID titleEntryId, UUID counterReportId, UUID providerId,
                                          CounterUsage usage) {
    return db.connection().preparedQuery("INSERT INTO " + db.usageTable()
            + "(id, titleEntryId,"
            + " counterReportId, counterReportTitle, providerId,"
            + " publicationDate, usageDateRange,"
            + " uniqueAccessCount, totalAccessCount, openAccess,"
            + " counterRelease, accessType, accessMethod, dataType)"
            + " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)")
        .execute(Tuple.of(UUID.randomUUID(), titleEntryId,
            counterReportId, usage.title(), providerId,
            usage.publicationDate(), usage.usageDateRange(),
            usage.uniqueItemRequests(), usage.totalItemRequests(),
            "OA_Gold".equals(usage.accessType()), usage.release(),
            usage.accessType(), usage.accessMethod(), usage.dataType()))
        .mapEmpty();
  }

  /**
   * Find or create the local title that will own a COUNTER usage record. Preserve existing links
   * and manual decisions, otherwise try matching by online ISSN, print ISSN or ISBN in that order
   * of preference.
   */
  private Future<UUID> persistKbTitleCounterTitleMatch(CounterUsage usage) {

    return db.connection().preparedQuery(
        "SELECT * FROM " + db.matchingTable()
            + " WHERE counterReportTitle = $1")
        .execute(Tuple.of(usage.title()))
        .compose(res1 -> {
          String identifier = null;
          String type = null;
          if (usage.onlineIssn() != null) {
            identifier = usage.onlineIssn();
            type = "issn";
          } else if (usage.printIssn() != null) {
            identifier = usage.printIssn();
            type = "issn";
          } else if (usage.isbn() != null) {
            identifier = usage.isbn();
            type = "isbn";
          }
          if (res1.iterator().hasNext()) {
            Row row = res1.iterator().next();
            UUID id = row.getUUID("id");
            Boolean kbManualMatch = row.getBoolean("kbmanualmatch");

            // Already matched or reserved for manual matching?
            if (row.getUUID("kbtitleid") != null || Boolean.TRUE.equals(kbManualMatch)) {
              return Future.succeededFuture(id);
            }
            // Else: Try matching
            return ermTitleLookup2(identifier, type).compose(erm -> {
              if (erm == null) {
                return Future.succeededFuture(id);
              }
              UUID kbTitleId = erm.getUUID(0);
              String kbTitleName = erm.getString(1);
              String publicationType = erm.getString(2);
              return db.connection().preparedQuery(
                  "UPDATE " + db.matchingTable()
                      + " SET"
                      + " kbTitleName = $2,"
                      + " kbTitleId = $3,"
                      + " publicationType = $4"
                      + " WHERE id = $1")
                  .execute(Tuple.of(id, kbTitleName, kbTitleId, publicationType)).map(id);
            });
          }
          return ermTitleLookup2(identifier, type).compose(erm -> {
            UUID kbTitleId = erm != null ? erm.getUUID(0) : null;
            String kbTitleName = erm != null ? erm.getString(1) : null;
            String publicationType = erm != null ? erm.getString(2) : null;

            return updateMatchEntry(kbTitleId, usage, publicationType)
                .compose(id -> {
                  if (id != null) {
                    return Future.succeededFuture(id);
                  }
                  return db.connection().preparedQuery(
                      " INSERT INTO " + db.matchingTable()
                          + "(id, counterReportTitle,"
                          + " kbTitleName, kbTitleId,"
                          + " kbManualMatch, printISSN, onlineISSN, ISBN, DOI, publicationType)"
                          + " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
                          + " ON CONFLICT (counterReportTitle) DO NOTHING")
                      .execute(Tuple.of(UUID.randomUUID(), usage.title(),
                          kbTitleName, kbTitleId,
                          false, usage.printIssn(), usage.onlineIssn(),
                          usage.isbn(), usage.doi(), publicationType))
                      .compose(x ->
                          db.connection().preparedQuery(
                              "SELECT id FROM " + db.matchingTable()
                                  + " WHERE counterReportTitle = $1")
                              .execute(Tuple.of(usage.title()))
                              .map(res2 -> res2.iterator().next().getUUID("id")));
                });
          });
        });
  }

  /**
   * Attach COUNTER metadata to a local title already identified by its knowledge base ID. Return
   * its local ID or {@code null} if no entry can be reused.
   */
  private Future<UUID> updateMatchEntry(UUID kbTitleId,
                                        CounterUsage usage, String publicationType) {

    if (kbTitleId == null) {
      return Future.succeededFuture(null);
    }
    return db.connection().preparedQuery("SELECT id FROM " + db.matchingTable()
            + " WHERE kbTitleId = $1")
        .execute(Tuple.of(kbTitleId)).compose(res -> {
          if (!res.iterator().hasNext()) {
            return Future.succeededFuture(null);
          }
          Row row = res.iterator().next();
          UUID id = row.getUUID("id");
          return db.connection().preparedQuery("UPDATE " + db.matchingTable()
                  + " SET"
                  + " counterReportTitle = $2,"
                  + " printISSN = $3,"
                  + " onlineISSN = $4,"
                  + " ISBN = $5,"
                  + " DOI = $6,"
                  + " publicationType = $7"
                  + " WHERE id = $1")
              .execute(Tuple.of(id, usage.title(), usage.printIssn(), usage.onlineIssn(),
                  usage.isbn(), usage.doi(), publicationType))
              .map(id);
        });
  }

  /**
   * Reuse identifier matches during a COUNTER import. If the original lookup misses, retry without
   * hyphens before caching the result.
   */
  private Future<Tuple> ermTitleLookup2(String identifier, String type) {
    if (identifier == null) {
      return Future.succeededFuture();
    }
    if (ermTitles.containsErmTitle(type, identifier)) {
      return Future.succeededFuture(ermTitles.getErmTitle(type, identifier));
    }
    // some titles do not have hyphen in identifier, so try that as well
    String identifierNoHyphen = identifier.replace("-", "");
    return ermTitleLookup(identifier, type)
        .compose(x -> x != null || identifierNoHyphen.equals(identifier)
            ? Future.succeededFuture(x)
            : ermTitleLookup(identifierNoHyphen, type)
        )
        .map(t -> {
          // cache the result including null : not found.
          ermTitles.addErmTitle(type, identifier, t);
          return t;
        });
  }

  /**
   * Search ERM by identifier and type for a COUNTER title. Return the first match or {@code null}
   * if there is none.
   */
  private Future<Tuple> ermTitleLookup(String identifier, String type) {
    // assuming identifier only has unreserved characters
    // what if there's more than one hit?
    String uri = "/erm/titles?"
        + "filters=(identifiers.identifier.ns.value%3D%3D" + type
        + "%26%26identifiers.identifier.value%3D%3D" + identifier + ")";
    return api.getRequestSend(routingContext, uri)
        .map(res -> {
          JsonArray ar = res.bodyAsJsonArray();
          return ar.isEmpty() ? null : AgreementLinesWithCosts.parseErmTitle(ar.getJsonObject(0));
        });
  }

  static class ErmTitles {
    Map<String, Tuple> entries = new HashMap<>();

    ErmTitles() {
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
}
