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
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.okapi.common.XOkapiHeaders;

/**
 * Imports title usage from COUNTER 4, 5 and 5.1 reports and matches titles to knowledge base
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
    String filter = "";
    if (id != null) {
      filter = "&query=id%3D%3D" + UUID.fromString(id);
    } else if (providerId != null) {
      filter = "&query=providerId%3D%3D" + UUID.fromString(providerId);
    }
    return importPage(filter, id, 0);
  }

  private record ReportMetadata(UUID id, UUID providerId, String release) {
    ReportMetadata(JsonObject row) {
      this(UUID.fromString(row.getString("id")), UUID.fromString(row.getString("providerId")),
          row.getString("release"));
    }
  }

  /** Fetch a bounded page of metadata and stream its reports one at a time. */
  private Future<Boolean> importPage(String filter, String id, int offset) {
    String uri = "/counter-reports?tiny=true&limit=" + (id == null ? 100 : 1)
        + "&offset=" + offset + filter;
    return api.getRequestSend(routingContext, uri, 404).compose(response -> {
      if (response.statusCode() == 404) {
        return Future.succeededFuture(false);
      }
      JsonObject page = response.bodyAsJsonObject();
      JsonArray reports = page.getJsonArray("counterReports");
      if (reports.isEmpty()) {
        return Future.succeededFuture(id == null);
      }
      Future<Boolean> result = Future.succeededFuture(true);
      for (int i = 0; i < reports.size(); i++) {
        ReportMetadata metadata = new ReportMetadata(reports.getJsonObject(i));
        if (id != null && !metadata.id().equals(UUID.fromString(id))) {
          return Future.failedFuture("Unexpected COUNTER report ID " + metadata.id());
        }
        result = result.compose(found -> found ? streamReport(metadata)
            : Future.succeededFuture(false));
      }
      int next = offset + reports.size();
      if (id == null && next < page.getInteger("totalRecords")) {
        return result.compose(found -> found ? importPage(filter, null, next)
            : Future.succeededFuture(false));
      }
      return result;
    });
  }

  /** The tiny response supplies all routing metadata, regardless of full report field order. */
  private Future<Boolean> streamReport(ReportMetadata metadata) {
    if (metadata.release() == null) {
      return Future.failedFuture("Missing COUNTER release for " + metadata.id());
    }
    if (!List.of("4", "5", "5.1").contains(metadata.release())) {
      log.error("Unsupported COUNTER release [{}]", metadata.release());
      return Future.succeededFuture(true);
    }
    String uri = "/counter-reports/" + metadata.id();
    JsonParser parser = JsonParser.newParser();
    Promise<Void> parsed = Promise.promise();
    List<Future<Void>> writes = new ArrayList<>();
    AtomicBoolean readingItems = new AtomicBoolean();
    parser.handler(event -> {
      String field = event.fieldName();
      if (event.type() == JsonEventType.START_ARRAY
          // R4: reportItems, R5, R5.1: Report_Items
          && ("reportItems".equals(field) || "Report_Items".equals(field))) {
        if (writes.isEmpty()) {
          writes.add(clearUsageReport(db, metadata.id()));
        }
        readingItems.set(true);
        parser.objectValueMode();
      } else if (readingItems.get() && event.type() == JsonEventType.END_ARRAY) {
        readingItems.set(false);
        parser.objectEventMode();
      } else if (readingItems.get() && event.isObject()) {
        writes.add(handleReport(metadata, event.objectValue()));
      }
    });
    parser.exceptionHandler(x -> parsed.tryFail("GET " + uri + " returned bad JSON: "
        + x.getMessage()));
    parser.endHandler(e -> parsed.tryComplete());
    return db.getOrMakeConnection().compose(connection ->
        api.getRequest(routingContext, uri).as(BodyCodec.jsonStream(parser)).send()
            .compose(response -> {
              if (response.statusCode() == 404) {
                return Future.succeededFuture(false);
              }
              if (response.statusCode() != 200) {
                return Future.failedFuture("GET " + uri + " returned status code "
                    + response.statusCode());
              }
              return parsed.future().compose(v -> Future.join(writes)).map(true);
            }))
        .eventually(() -> Future.join(writes).eventually(db::closeConnection));
  }

  /** Resolve a title and store the associated usage observations. */
  private Future<Void> handleReport(ReportMetadata metadata, JsonObject item) {
    String release = metadata.release();
    List<CounterUsage> usages = "5.1".equals(release)
        ? CounterReport51Parser.parseUsage(release, item)
        : CounterReport45Parser.parseUsage(release, item);

    if (usages == null || usages.isEmpty()) {
      return Future.succeededFuture();
    }

    return persistKbTitleCounterTitleMatch(usages.getFirst())
      .compose(titleEntryId -> {
        List<Future<Void>> inserts = new ArrayList<>();
        for (CounterUsage usage : usages) {
          log.info("handleReport release={} title={} match={}",
              usage.release(), usage.title(), usage.onlineIssn());
          inserts.add(persistUsageReport(titleEntryId, metadata.id(),
              metadata.providerId(), usage));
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
            "OA_Gold".equals(usage.accessType()) || "Open".equals(usage.accessType()),
            usage.release(),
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
