package org.folio.eusage.reports.api;

import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.parsetools.JsonEventType;
import io.vertx.core.parsetools.JsonParser;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.client.HttpRequest;
import io.vertx.ext.web.client.HttpResponse;
import io.vertx.ext.web.client.WebClient;
import io.vertx.ext.web.codec.BodyCodec;
import io.vertx.ext.web.openapi.router.RouterBuilder;
import io.vertx.openapi.contract.OpenAPIContract;
import io.vertx.openapi.contract.Operation;
import io.vertx.openapi.contract.Parameter;
import io.vertx.openapi.validation.RequestParameter;
import io.vertx.openapi.validation.ValidatedRequest;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowIterator;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.RowStream;
import io.vertx.sqlclient.SqlConnection;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.tlib.RouterCreator;
import org.folio.tlib.TenantInitHooks;
import org.folio.tlib.postgres.PgCqlDefinition;
import org.folio.tlib.postgres.PgCqlQuery;
import org.folio.tlib.postgres.TenantPgPool;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldAlwaysMatches;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldBoolean;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldText;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldUuid;
import org.folio.tlib.util.TenantUtil;

// Define a constant instead of duplicating this literal
@java.lang.SuppressWarnings({"squid:S1192"})
public class EusageReportsApi implements RouterCreator, TenantInitHooks {
  private static final Logger log = LogManager.getLogger(EusageReportsApi.class);

  private final WebClient webClient;

  static final String LIMIT_ALL = "?limit=2147483647";

  public EusageReportsApi(WebClient webClient) {
    this.webClient = webClient;
  }

  static String titleEntriesTable(TenantPgPool pool) {
    return pool.getSchema() + ".title_entries";
  }

  static String packageEntriesTable(TenantPgPool pool) {
    return pool.getSchema() + ".package_entries";
  }

  static String titleDataTable(TenantPgPool pool) {
    return pool.getSchema() + ".title_data";
  }

  static String agreementEntriesTable(TenantPgPool pool) {
    return pool.getSchema() + ".agreement_entries";
  }

  static String subscriptionCostsView(TenantPgPool pool) {
    return pool.getSchema() + ".aggregated_subscription_costs";
  }

  static String statusTable(TenantPgPool pool) {
    return pool.getSchema() + ".status";
  }

  static void failHandler(RoutingContext ctx) {
    Throwable t = ctx.failure();
    // both semantic errors and syntax errors are from same pile ... Choosing 400 over 422.
    int statusCode = t.getClass().getName().startsWith("io.vertx.ext.web.handler") ? 400 : 500;
    failHandler(statusCode, ctx,
        t.getCause() == null ? t.getMessage() : t.getCause().getMessage());
  }

  static void failHandler(RoutingContext ctx, Throwable e) {
    log.error(e.getMessage(), e);
    failHandler(400, ctx, e.getMessage());
  }

  static void failHandler(int statusCode, RoutingContext ctx, String msg) {
    ctx.response().setStatusCode(statusCode);
    ctx.response().putHeader("Content-Type", "text/plain");
    ctx.response().end(msg != null ? msg : "Failure");
  }

  static String stringOrNull(RequestParameter requestParameter) {
    return requestParameter == null ? null : requestParameter.getString();
  }

  private static JsonObject copyWithoutNulls(JsonObject obj) {
    JsonObject n = new JsonObject();
    obj.getMap().forEach((key, value) -> {
      if (value != null) {
        if (value instanceof UUID) {
          n.put(key, value.toString());
        } else {
          n.put(key, value);
        }
      }
    });
    return n;
  }

  /**
   * Finish a streamed collection with the total record count, requested facets and any diagnostic
   * raised while reading the rows.
   */
  static void resultFooter(RoutingContext ctx, RowSet<Row> rowSet, List<String[]> facets,
      String diagnostic) {

    JsonObject resultInfo = new JsonObject();
    int count = 0;
    JsonArray facetArray = new JsonArray();
    if (rowSet != null) {
      int pos = 0;
      Row row = rowSet.iterator().next();
      count = row.getInteger(pos);
      for (String [] facetEntry : facets) {
        pos++;
        JsonObject facetObj = null;
        final String facetType = facetEntry[0];
        final String facetValue = facetEntry[1];
        for (int i = 0; i < facetArray.size(); i++) {
          facetObj = facetArray.getJsonObject(i);
          if (facetType.equals(facetObj.getString("type"))) {
            break;
          }
          facetObj = null;
        }
        if (facetObj == null) {
          facetObj = new JsonObject();
          facetObj.put("type", facetType);
          facetObj.put("facetValues", new JsonArray());
          facetArray.add(facetObj);
        }
        JsonArray facetValues = facetObj.getJsonArray("facetValues");
        facetValues.add(new JsonObject()
            .put("value", facetValue)
            .put("count", row.getInteger(pos)));
      }
    }
    resultInfo.put("totalRecords", count);
    JsonArray diagnostics = new JsonArray();
    if (diagnostic != null) {
      diagnostics.add(new JsonObject().put("message", diagnostic));
    }
    resultInfo.put("diagnostics", diagnostics);
    resultInfo.put("facets", facetArray);
    ctx.response().write("], \"resultInfo\": " + resultInfo.encode() + "}");
    ctx.response().end();
  }

  /**
   * Stream query rows as JSON using the collection's row mapper. Run the count query after the
   * last row so the response can include totals without buffering the collection.
   */
  static Future<Void> streamResult(RoutingContext ctx, SqlConnection sqlConnection,
      String query, String cnt, String property, List<String[]> facets,
      Function<Row, JsonObject> handler) {

    return sqlConnection.prepare(query)
        .compose(pq ->
            sqlConnection.begin().compose(tx -> {
              ctx.response().setChunked(true);
              ctx.response().putHeader("Content-Type", "application/json");
              ctx.response().write("{ \"" + property + "\" : [");
              AtomicBoolean first = new AtomicBoolean(true);
              RowStream<Row> stream = pq.createStream(50);
              stream.handler(row -> {
                if (!first.getAndSet(false)) {
                  ctx.response().write(",");
                }
                JsonObject response = handler.apply(row);
                ctx.response().write(copyWithoutNulls(response).encode());
              });
              stream.endHandler(end -> sqlConnection.query(cnt).execute()
                  .onSuccess(cntRes -> resultFooter(ctx, cntRes, facets, null))
                  .onFailure(f -> {
                    log.error(f.getMessage(), f);
                    resultFooter(ctx, null, facets, f.getMessage());
                  })
                  .eventually(() -> tx.commit().compose(y -> sqlConnection.close()).mapEmpty()));
              stream.exceptionHandler(e -> {
                log.error("stream error {}", e.getMessage(), e);
                resultFooter(ctx, null, facets, e.getMessage());
                tx.commit().compose(y -> sqlConnection.close());
              });
              return Future.succeededFuture();
            })
        );
  }

  /**
   * Serve a paginated collection from a single SQL source when the endpoint needs neither facets
   * nor duplicate elimination.
   */
  static Future<Void> streamResult(RoutingContext ctx, TenantPgPool pool, String from,
                                   String orderByClause, String property, Function<Row, JsonObject> handler) {

    return streamResult(ctx, pool, null, null, List.of(from), Collections.EMPTY_LIST,
        orderByClause, property, handler);
  }

  /**
   * Build the ordered page query and separate counts for all matching records and each requested
   * facet. Title searches can count distinct titles across multiple usage records.
   */
  static Future<Void> streamResult(RoutingContext ctx, TenantPgPool pool,
      String distinctMain, String distinctCount,
      List<String> fromList, List<String[]> facets, String orderByClause,
      String property,
      Function<Row, JsonObject> handler) {
    String offset = ctx.request().params().get("offset");
    String limit = ctx.request().params().get("limit");
    String query = "SELECT " + (distinctMain != null ? "DISTINCT ON (" + distinctMain + ")" : "")
        + " * FROM " + fromList.getFirst()
        + (orderByClause == null ?  "" : " ORDER BY " + orderByClause)
        + " LIMIT " + limit + " OFFSET " + offset;
    log.info("query={}", query);
    StringBuilder countQuery = new StringBuilder("SELECT");
    int pos = 0;
    for (String from : fromList) {
      if (pos > 0) {
        countQuery.append(",\n");
      }
      countQuery.append("(SELECT COUNT(")
          .append(distinctCount != null ? "DISTINCT " + distinctCount : "*")
          .append(") FROM ")
          .append(from)
          .append(") AS cnt").append(pos);
      pos++;
    }
    log.info("cnt={}", countQuery.toString());
    return pool.getConnection()
        .compose(sqlConnection -> streamResult(ctx, sqlConnection, query, countQuery.toString(),
            property, facets, handler)
            .onFailure(x -> sqlConnection.close()));
  }

  /**
   * Populate missing request parameters with defaults declared in the OpenAPI
   * specification. Report handlers read parameters directly from the request,
   * so defaults must be available there before processing begins.
   * Explicitly supplied parameter values are preserved.
   */
  static void getParameterDefaults(RoutingContext ctx) {
    Operation operation = (Operation) ctx.currentRoute().metadata().get("openApiOperation");
    if (operation != null) {
      for (Parameter specParameter : operation.getParameters()) {
        String specName = specParameter.getName();
        Object specDefault = specParameter.getSchema().get("default");
        if (specDefault != null && !ctx.request().params().contains(specName)) {
          ctx.request().params().add(specName, specDefault.toString());
        }
      }
    }
  }

  /**
   * List titles and their knowledge base matches, optionally restricting them to a COUNTER report
   * or provider and returning counts by matching status.
   */
  Future<Void> getReportTitles(Vertx vertx, RoutingContext ctx) {
    PgCqlDefinition definition = PgCqlDefinition.create();
    definition.addField("cql.allRecords", new PgCqlFieldAlwaysMatches());
    definition.addField("id", new PgCqlFieldUuid()
        .withColumn("title_entries.id"));
    definition.addField("counterReportTitle", new PgCqlFieldText().withFullText().withExact()
        .withColumn("title_entries.counterreporttitle"));
    definition.addField("ISBN", new PgCqlFieldText().withExact()
        .withColumn("title_entries.isbn"));
    definition.addField("printISSN", new PgCqlFieldText().withExact()
        .withColumn("title_entries.printissn"));
    definition.addField("onlineISSN", new PgCqlFieldText().withExact()
        .withColumn("title_entries.onlineissn"));
    definition.addField("kbTitleId", new PgCqlFieldUuid()
        .withColumn("title_entries.kbtitleid"));
    definition.addField("kbManualMatch", new PgCqlFieldBoolean()
        .withColumn("title_entries.kbmanualmatch"));

    // The Open API 3.0 parser in Vert.x 5.0 appears to not support validation of all
    // the possible CQL query strings that are needed for operating the report titles API.
    // Thus validating some parameters programmatically.
    try {
      String offsetParam = ctx.request().params().get("offset");
      String limitParam = ctx.request().params().get("limit");
      if (limitParam != null && Integer.parseInt(limitParam) < 0) {
        throw new IllegalArgumentException("limit in location QUERY: value should be >= 0");
      }
      if (offsetParam != null && Integer.parseInt(offsetParam) < 0) {
        throw new IllegalArgumentException("offset in location QUERY: value should be >= 0");
      }
    } catch (NumberFormatException nfe) {
      throw new IllegalArgumentException("Parameters limit and offset must be integers: "
            + nfe.getMessage());
    }

    final String counterReportId = ctx.request().getParam("counterReportId");
    final String providerId = ctx.request().getParam("providerId");
    final TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    final String distinctCount = titleEntriesTable(pool) + ".id";
    final String query = ctx.request().getParam("query");
    final String facets = ctx.request().getParam("facets");
    String [] facetsList = facets == null
        ? new String[0]
        : facets.split(",");

    boolean includeStatusFacet = false;
    for (String name : facetsList) {
      if ("status".equals(name)) {
        includeStatusFacet = true;
      } else {
        throw new IllegalArgumentException("Unsupported facet: " + name);
      }
    }
    List<String> fromList = new ArrayList<>(); // main query and facet queries
    PgCqlQuery pgCqlQuery = definition.parse(query);
    String orderByFields = pgCqlQuery.getOrderByFields();
    String distinctMain = distinctCount;
    if (orderByFields != null) {
      distinctMain = orderByFields + "," + distinctMain;
    }
    final String orderByClause = pgCqlQuery.getOrderByClause();
    fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, pool));

    List<String[]> statusValues = new ArrayList<>();
    if (includeStatusFacet) {
      // add query for each status facet
      statusValues.add(new String[]{"status", "matched"});
      statusValues.add(new String[]{"status", "unmatched"});
      statusValues.add(new String[]{"status", "ignored"});

      pgCqlQuery = definition.parse(query, "kbTitleId = \"\"");
      fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, pool));

      pgCqlQuery = definition.parse(query,
          "cql.allRecords = 1 NOT kbTitleId = \"\" AND kbManualMatch = false");
      fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, pool));

      pgCqlQuery = definition.parse(query,
          "cql.allRecords = 1 NOT kbTitleId = \"\" AND kbManualMatch = true");
      fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, pool));
    }
    return streamResult(ctx, pool, distinctMain, distinctCount, fromList, statusValues,
        orderByClause,"titles",
        row -> new JsonObject()
            .put("id", row.getUUID("id"))
            .put("counterReportTitle", row.getString("counterreporttitle"))
            .put("kbTitleName", row.getString("kbtitlename"))
            .put("kbTitleId", row.getUUID("kbtitleid"))
            .put("kbManualMatch", row.getBoolean("kbmanualmatch"))
            .put("printISSN", row.getString("printissn"))
            .put("onlineISSN", row.getString("onlineissn"))
            .put("ISBN", row.getString("isbn"))
            .put("DOI", row.getString("doi"))
            .put("publicationType", row.getString("publicationtype"))
    );
  }

  /**
   * Build the SQL source for a title search or facet count. Join usage data when the search is
   * scoped to a COUNTER report or provider.
   */
  private String getFromTitleDataForeignKey(PgCqlQuery pgCqlQuery, String counterReportId,
      String providerId, TenantPgPool pool) {

    String cqlWhere = pgCqlQuery.getWhereClause();
    String from = titleEntriesTable(pool);
    if (counterReportId != null) {
      from = from + " INNER JOIN " + titleDataTable(pool)
          + " ON titleEntryId = " + titleEntriesTable(pool) + ".id"
          + " WHERE counterReportId = '" + UUID.fromString(counterReportId) + "'";
      if (cqlWhere != null) {
        from = from + " AND " + cqlWhere;
      }
    } else if (providerId != null) {
      from = from + " INNER JOIN " + titleDataTable(pool)
          + " ON titleEntryId = " + titleEntriesTable(pool) + ".id"
          + " WHERE providerId = '" + UUID.fromString(providerId) + "'";
      if (cqlWhere != null) {
        from = from + " AND " + cqlWhere;
      }
    } else {
      if (cqlWhere != null) {
        from = from + " WHERE " + cqlWhere;
      }
    }
    return from;
  }

  /**
   * Save matches between COUNTER titles and knowledge base titles submitted by a client,
   * typically the Match Editor in {@code ui-plugin-eusage-reports}. The {@code kbManualMatch}
   * flag defaults to {@code true} so subsequent COUNTER imports preserve the user's decision,
   * including a decision to leave a title unmatched.
   */
  Future<Void> postReportTitles(Vertx vertx, RoutingContext ctx) {
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    ValidatedRequest request = ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    return pool.getConnection()
        .compose(sqlConnection -> {
          Future<Object> future = Future.succeededFuture();
          final JsonArray titles = request.getBody().getJsonObject().getJsonArray("titles");
          for (int i = 0; i < titles.size(); i++) {
            final JsonObject titleEntry = titles.getJsonObject(i);
            UUID id = UUID.fromString(titleEntry.getString("id"));
            String kbTitleName = titleEntry.getString("kbTitleName");
            String kbTitleIdStr = titleEntry.getString("kbTitleId");
            Boolean kbManualMatch = titleEntry.getBoolean("kbManualMatch", true);
            future = future.compose(x ->
                sqlConnection.preparedQuery("UPDATE " + titleEntriesTable(pool)
                        + " SET"
                        + " kbTitleName = $2,"
                        + " kbTitleId = $3,"
                        + " kbManualMatch = $4"
                        + " WHERE id = $1")
                    .execute(Tuple.of(id, kbTitleName, kbTitleIdStr == null
                        ? null : UUID.fromString(kbTitleIdStr), kbManualMatch))
                    .compose(rowSet -> {
                      if (rowSet.rowCount() == 0) {
                        return Future.failedFuture("title " + id + " matches nothing");
                      }
                      return Future.succeededFuture();
                    }));
          }
          return future
              .eventually(sqlConnection::close)
              .onFailure(x -> log.error(x.getMessage(), x));
        })
        .compose(x -> {
          ctx.response().setStatusCode(204);
          ctx.response().end();
          return Future.succeededFuture();
        });
  }

  /**
   * List package memberships so clients can identify the titles covered by a package subscription.
   */
  Future<Void> getReportPackages(Vertx vertx, RoutingContext ctx) {
    PgCqlDefinition definition = PgCqlDefinition.create();
    definition.addField("kbPackageId", new PgCqlFieldUuid());
    definition.addField("kbPackageName", new PgCqlFieldText().withFullText());
    definition.addField("kbTitleId", new PgCqlFieldUuid());

    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String,RequestParameter> parameters = validatedRequest.getQuery();
    final TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));

    PgCqlQuery pgCqlQuery = definition.parse(stringOrNull(parameters.get("query")));
    String cqlWhere = pgCqlQuery.getWhereClause();

    String from = packageEntriesTable(pool);
    if (cqlWhere != null) {
      from = from + " WHERE " + cqlWhere;
    }
    return streamResult(ctx, pool, from, pgCqlQuery.getOrderByClause(), "packages",
        row -> new JsonObject()
            .put("kbPackageId", row.getUUID("kbpackageid"))
            .put("kbPackageName", row.getString("kbpackagename"))
            .put("kbTitleId", row.getUUID("kbtitleid"))
    );
  }

  /**
   * Stream individual usage records with their source report, provider, dates and request counts
   * for inspection before aggregation.
   */
  Future<Void> getTitleData(Vertx vertx, RoutingContext ctx) {
    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String,RequestParameter> parameters = validatedRequest.getQuery();

    PgCqlDefinition definition = PgCqlDefinition.create();
    definition.addField("cql.allRecords", new PgCqlFieldAlwaysMatches());
    definition.addField("id", new PgCqlFieldUuid());
    definition.addField("counterReportId", new PgCqlFieldUuid());

    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    String from = titleDataTable(pool);
    PgCqlQuery pgCqlQuery = definition.parse(stringOrNull(parameters.get("query")));
    String cqlWhere = pgCqlQuery.getWhereClause();
    if (cqlWhere != null) {
      from = from + " WHERE " + cqlWhere;
    }
    return streamResult(ctx, pool, from, pgCqlQuery.getOrderByClause(), "data",
        row -> {
          JsonObject obj = new JsonObject()
              .put("id", row.getUUID("id"))
              .put("titleEntryId", row.getUUID("titleentryid"))
              .put("counterReportId", row.getUUID("counterreportid"))
              .put("counterReportTitle", row.getString("counterreporttitle"))
              .put("providerId", row.getUUID("providerid"))
              .put("usageDateRange", row.getString("usagedaterange"))
              .put("uniqueAccessCount", row.getInteger("uniqueaccesscount"))
              .put("totalAccessCount", row.getInteger("totalaccesscount"))
              .put("openAccess", row.getBoolean("openaccess"));
          LocalDate publicationDate = row.getLocalDate("publicationdate");
          if (publicationDate != null) {
            obj.put("publicationDate",
                publicationDate.format(DateTimeFormatter.ISO_LOCAL_DATE));
          }
          return obj;
        }
    );
  }

  /**
   * Handle a request to import COUNTER titles and usage, reporting a missing source report to the
   * caller.
   */
  Future<Void> postFromCounter(Vertx vertx, RoutingContext ctx) {
    return populateCounterReportTitles(vertx, ctx)
        .onFailure(x -> log.error(x.getMessage(), x))
        .compose(x -> {
          if (Boolean.TRUE.equals(x)) {
            ctx.response().setStatusCode(200);
            ctx.response().putHeader("Content-Type", "application/json");
            ctx.response().end("{}");
            return Future.succeededFuture();
          }
          failHandler(404, ctx, "Not Found");
          return Future.succeededFuture();
        });
  }

  /**
   * Extract the knowledge base ID, title name and publication type used to link usage to
   * subscriptions and filter reports by format.
   */
  static Tuple parseErmTitle(JsonObject resource) {
    UUID titleId = UUID.fromString(resource.getString("id"));
    JsonObject pubObj = resource.getJsonObject("publicationType");
    String publicationType = pubObj == null ? null : pubObj.getString("value");
    return Tuple.of(titleId, resource.getString("name"), publicationType);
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
    return getRequestSend(ctx, uri)
        .map(res -> {
          JsonArray ar = res.bodyAsJsonArray();
          return ar.isEmpty() ? null : parseErmTitle(ar.getJsonObject(0));
        });
  }

  /**
   * Fetch a title by its known ERM ID to complete the local record for an agreement entitlement.
   */
  Future<Tuple> ermTitleLookup(RoutingContext ctx, UUID id) {
    String uri = "/erm/titles/" + id;
    return getRequestSend(ctx, uri)
        .map(res -> parseErmTitle(res.bodyAsJsonObject()));
  }

  /**
   * Resolve a subscribed package to the knowledge base title IDs whose usage can contribute to the
   * agreement's reports.
   */
  Future<List<UUID>> ermPackageContentLookup(RoutingContext ctx, UUID id) {
    // example: /erm/packages/dfb61870-1252-4ece-8f75-db02faf4ab82/content
    String uri = "/erm/packages/" + id + "/content";
    return ermFetch(ctx, uri)
        .map(ar -> {
          List<UUID> list = new ArrayList<>();
          for (int i = 0; i < ar.size(); i++) {
            JsonObject pti = ar.getJsonObject(i).getJsonObject("pti");
            JsonObject titleInstance = pti.getJsonObject("titleInstance");
            UUID kbTitleId = UUID.fromString(titleInstance.getString("id"));
            list.add(kbTitleId);
          }
          return list;
        });
  }

  /**
   * Start collecting all pages of an ERM collection, such as package contents or agreement lines.
   */
  Future<JsonArray> ermFetch(RoutingContext ctx, String uri) {
    return ermFetch(ctx, uri, 1, new JsonArray());
  }

  /**
   * Append one ERM page to the accumulated records and continue until an empty page marks the end
   * of the collection.
   */
  Future<JsonArray> ermFetch(RoutingContext ctx, String uri, int page, JsonArray result) {
    char sep = uri.contains("?") ? '&' : '?';
    final String pageUri = uri + sep + "perPage=100&page=" + page;
    return getRequestSend(ctx, pageUri)
        .compose(res -> {
          JsonArray ar = res.body().toJsonArray();
          if (ar.isEmpty()) {
            return Future.succeededFuture(result);
          }
          result.addAll(ar);
          return ermFetch(ctx, uri, page + 1, result);
        });
  }

  /**
   * Attach COUNTER metadata to a local title already identified by its knowledge base ID. Return
   * its local ID or {@code null} if no entry can be reused.
   */
  Future<UUID> updateTitleEntryByKbTitle(TenantPgPool pool, SqlConnection con, UUID kbTitleId,
      String counterReportTitle, String printIssn, String onlineIssn, String isbn, String doi,
      String publicationType) {

    if (kbTitleId == null) {
      return Future.succeededFuture(null);
    }
    return con.preparedQuery("SELECT id FROM " + titleEntriesTable(pool)
            + " WHERE kbTitleId = $1")
        .execute(Tuple.of(kbTitleId)).compose(res -> {
          if (!res.iterator().hasNext()) {
            return Future.succeededFuture(null);
          }
          Row row = res.iterator().next();
          UUID id = row.getUUID("id");
          return con.preparedQuery("UPDATE " + titleEntriesTable(pool)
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
   * Find or create the local title that will own a COUNTER usage record. Preserve existing links
   * and manual decisions, otherwise try matching by online ISSN, print ISSN or ISBN in that order
   * of preference.
   */
  Future<UUID> upsertTitleEntryCounterReport(TenantPgPool pool, SqlConnection con,
      RoutingContext ctx, CounterReportContext context, String counterReportTitle,
      String printIssn, String onlineIssn, String isbn, String doi) {

    return con.preparedQuery("SELECT * FROM " + titleEntriesTable(pool)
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
              return con.preparedQuery("UPDATE " + titleEntriesTable(pool)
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

            return updateTitleEntryByKbTitle(pool, con, kbTitleId,
                counterReportTitle, printIssn, onlineIssn, isbn, doi, publicationType)
                .compose(id -> {
                  if (id != null) {
                    return Future.succeededFuture(id);
                  }
                  return con.preparedQuery(" INSERT INTO " + titleEntriesTable(pool)
                          + "(id, counterReportTitle,"
                          + " kbTitleName, kbTitleId,"
                          + " kbManualMatch, printISSN, onlineISSN, ISBN, DOI, publicationType)"
                          + " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
                          + " ON CONFLICT (counterReportTitle) DO NOTHING")
                      .execute(Tuple.of(UUID.randomUUID(), counterReportTitle,
                          kbTitleName, kbTitleId,
                          false, printIssn, onlineIssn, isbn, doi, publicationType))
                      .compose(x ->
                          con.preparedQuery("SELECT id FROM " + titleEntriesTable(pool)
                                  + " WHERE counterReportTitle = $1")
                              .execute(Tuple.of(counterReportTitle))
                              .map(res2 -> res2.iterator().next().getUUID("id")));
                });
          });
        });
  }

  /**
   * Ensure an entitled title has a local entry and publication type so it can appear in reports
   * even before any matching usage arrives.
   */
  Future<Void> createTitleFromAgreement(TenantPgPool pool, SqlConnection con,
      UUID kbTitleId, RoutingContext ctx) {

    if (kbTitleId == null) {
      return Future.succeededFuture();
    }
    return con.preparedQuery("SELECT * FROM " + titleEntriesTable(pool)
            + " WHERE kbTitleId = $1")
        .execute(Tuple.of(kbTitleId))
        .compose(res -> {
          Row row = res.iterator().hasNext() ? res.iterator().next() : null;
          if (row != null && row.getString("publicationtype") != null) {
            return Future.succeededFuture();
          }
          final UUID id = row != null ? row.getUUID("id") : null;
          return ermTitleLookup(ctx, kbTitleId).compose(erm -> {
            String kbTitleName = erm.getString(1);
            String publicationType = erm.getString(2);
            if (id == null) {
              return con.preparedQuery("INSERT INTO " + titleEntriesTable(pool)
                      + "(id, kbTitleName, kbTitleId, kbManualMatch, publicationType)"
                      + " VALUES ($1, $2, $3, $4, $5)")
                  .execute(Tuple.of(UUID.randomUUID(), kbTitleName, kbTitleId, false,
                      publicationType))
                  .mapEmpty();
            } else {
              return con.preparedQuery("UPDATE " + titleEntriesTable(pool)
                      + " SET publicationType = $2 WHERE id = $1")
                  .execute(Tuple.of(id, publicationType))
                  .mapEmpty();
            }
          });
        });
  }

  /**
   * Replace the local membership of a subscribed package with its current ERM contents and ensure
   * each member has a title entry.
   */
  Future<Void> createPackageFromAgreement(TenantPgPool pool, SqlConnection con, UUID kbPackageId,
      String kbPackageName, RoutingContext ctx) {

    return ermPackageContentLookup(ctx, kbPackageId)
        .compose(list -> {
          Future<Void> future = con.preparedQuery("DELETE FROM " + packageEntriesTable(pool)
              + " WHERE kbPackageId = $1").execute(Tuple.of(kbPackageId)).mapEmpty();
          for (UUID kbTitleId : list) {
            future = future.compose(x -> createTitleFromAgreement(pool, con, kbTitleId, ctx));
            future = future.compose(x ->
                con.preparedQuery("INSERT INTO " + packageEntriesTable(pool)
                        + "(kbPackageId, kbPackageName, kbTitleId)"
                        + "VALUES ($1, $2, $3)")
                    .execute(Tuple.of(kbPackageId, kbPackageName, kbTitleId))
                    .mapEmpty()
            );
          }
          return future;
        });
  }

  /**
   * Delete a report's previous usage observations before reimporting it, retaining the shared
   * title entries and their matches.
   */
  static Future<Void> clearTdEntry(TenantPgPool pool, SqlConnection con, UUID counterReportId) {
    return con.preparedQuery("DELETE FROM " + titleDataTable(pool)
            + " WHERE counterReportId = $1")
        .execute(Tuple.of(counterReportId))
        .mapEmpty();
  }

  /**
   * Store one title's usage counts, dates and access classification with the source report and
   * provider for later aggregation.
   */
  static Future<Void> insertTdEntry(TenantPgPool pool, SqlConnection con, UUID titleEntryId,
      UUID counterReportId, String counterReportTitle,
      UUID providerId, LocalDate publicationDate,
      String usageDateRange,
      int uniqueAccessCount, int totalAccessCount, boolean openAccess) {
    return con.preparedQuery("INSERT INTO " + titleDataTable(pool)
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
   * Process one COUNTER item with a title. Resolve its local title entry and store total and
   * unique requests with the usage period, publication date and open access flag.
   */
  Future<Void> handleReport(TenantPgPool pool, SqlConnection con, RoutingContext ctx,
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
    return upsertTitleEntryCounterReport(pool, con, ctx, context,
        counterReportTitle, printIssn, onlineIssn, isbn, doi)
        .compose(titleEntryId -> insertTdEntry(pool, con, titleEntryId, counterReportId,
            counterReportTitle, providerId, pubdate, usageDateRange,
            uniqueAccessCount, totalAccessCount, openAccess));
  }

  /**
   * Build a GET request to a supporting FOLIO module using the caller's Okapi URL, tenant and
   * token.
   */
  HttpRequest<Buffer> getRequest(RoutingContext ctx, String uri) {
    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String,RequestParameter> headers = validatedRequest.getHeaders();

    final String okapiUrl = stringOrNull(headers.get(XOkapiHeaders.URL));
    final String tenant = stringOrNull(headers.get(XOkapiHeaders.TENANT));
    final String token = stringOrNull(headers.get(XOkapiHeaders.TOKEN));
    log.info("GET {} request", uri);
    return webClient.request(HttpMethod.GET, new RequestOptions().setAbsoluteURI(okapiUrl + uri))
        .putHeader(XOkapiHeaders.TOKEN, token)
        .putHeader(XOkapiHeaders.TENANT, tenant);
  }

  /**
   * Fetch source data for an import, allowing the caller to handle one additional HTTP status
   * alongside a successful response.
   */
  Future<HttpResponse<Buffer>> getRequestSend(RoutingContext ctx, String uri, int other) {
    return getRequest(ctx, uri).send().map(res -> {
      if (res.statusCode() != 200 && res.statusCode() != other) {
        log.error("GET {} returned status code {}: {}", uri, res.statusCode(), res.bodyAsString());
        throw new RuntimeException("GET " + uri + " returned status code " + res.statusCode());
      }
      log.info("{}", res.bodyAsString());
      return res;
    });
  }

  /**
   * Fetch a required record or collection from another FOLIO module, failing the import on any
   * status other than 200.
   */
  Future<HttpResponse<Buffer>> getRequestSend(RoutingContext ctx, String uri) {
    return getRequestSend(ctx, uri, -1);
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
    Map<String,RequestParameter> headers = validatedRequest.getHeaders();
    final String okapiUrl = stringOrNull(headers.get(XOkapiHeaders.URL));
    final String id = validatedRequest.getBody().getJsonObject().getString("counterReportId");
    final String providerId = validatedRequest.getBody().getJsonObject().getString("providerId");

    if (okapiUrl == null) {
      return Future.failedFuture("Missing " + XOkapiHeaders.URL);
    }
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    return populateCounterReportTitles(new CounterReportContext(ctx, pool), id, providerId,0);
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
    return context.pool.getConnection().compose(con -> {
      populateCounterReportHandle(context, parser, futures, pathSize, totalRecords, con);
      parser.exceptionHandler(x -> {
        log.error("GET {} returned bad JSON: {}", uri, x.getMessage(), x);
        promise.tryFail("GET " + uri + " returned bad JSON: " + x.getMessage());
      });
      parser.endHandler(e ->
          Future.all(futures)
              .onComplete(x -> promise.handle(x.mapEmpty()))
      );
      return getRequest(context.ctx, uri)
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
        futures.add(handleReport(context.pool, con, context.ctx, reportObj, context));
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
                clearTdEntry(context.pool, con, UUID.fromString(reportObj.getString("id")))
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
   * Stream imported agreement entries so clients can inspect the entitlement, coverage and
   * purchase details used in cost reports.
   */
  Future<Void> getReportData(Vertx vertx, RoutingContext ctx) {
    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String,RequestParameter> parameters = validatedRequest.getQuery();

    PgCqlDefinition definition = PgCqlDefinition.create();
    definition.addField("cql.allRecords", new PgCqlFieldAlwaysMatches());
    definition.addField("id", new PgCqlFieldUuid());
    definition.addField("kbTitleId", new PgCqlFieldUuid());
    definition.addField("kbPackageId", new PgCqlFieldUuid());
    definition.addField("agreementLineId", new PgCqlFieldUuid());
    definition.addField("agreementId", new PgCqlFieldUuid());

    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    String from = agreementEntriesTable(pool);
    PgCqlQuery pgCqlQuery = definition.parse(stringOrNull(parameters.get("query")));
    String cqlWhere = pgCqlQuery.getWhereClause();
    if (cqlWhere != null) {
      from = from + " WHERE " + cqlWhere;
    }

    return streamResult(ctx, pool, from, pgCqlQuery.getOrderByClause(),
        "data", row ->
            new JsonObject()
                .put("id", row.getUUID("id"))
                .put("kbTitleId", row.getUUID("kbtitleid"))
                .put("kbPackageId", row.getUUID("kbpackageid"))
                .put("type", row.getString("type"))
                .put("agreementId", row.getUUID("agreementid"))
                .put("agreementLineId", row.getUUID("agreementlineid"))
                .put("poLineId", row.getUUID("polineid"))
                .put("encumberedCost", row.getNumeric("encumberedcost"))
                .put("invoicedCost", row.getNumeric("invoicedcost"))
                .put("fiscalYearRange", row.getString("fiscalyearrange"))
                .put("subscriptionDateRange", row.getString("subscriptiondaterange"))
                .put("coverageDateRanges", row.getString("coveragedateranges"))
                .put("orderType", row.getString("ordertype"))
                .put("invoiceNumber", row.getString("invoicenumber"))
                .put("poLineNumber", row.getString("polinenumber"))
    );
  }

  /**
   * Check that the source agreement exists before replacing its local reporting data.
   */
  Future<Boolean> agreementExists(RoutingContext ctx, UUID agreementId) {
    final String uri = "/erm/sas/" + agreementId;
    return getRequestSend(ctx, uri, 404)
        .map(res -> res.statusCode() != 404);
  }

  /**
   * Fetch the parent purchase order to determine the order type for an agreement cost.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-orders-storage/schemas/purchase_order.json">
   * purchase order schema</a>
   * @param id purchase order ID.
   * @param ctx routing context.
   * @return purchase order object.
   */
  Future<JsonObject> lookupPurchaseOrderLine(UUID id, RoutingContext ctx) {
    String uri = "/orders/composite-orders/" + id;
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Record the purchase order type for cost reporting, defaulting to ongoing when unspecified.
   * @param poLine po line object.
   * @param ctx routing context.
   * @param result JSON object with "orderType" is being set.
   * @return future result.
   */
  Future<Void> getOrderType(JsonObject poLine, RoutingContext ctx, JsonObject result) {
    String purchaseOrderId = poLine.getString("purchaseOrderId");
    if (purchaseOrderId == null) {
      result.put("orderType", "Ongoing");
      return Future.succeededFuture();
    }
    return lookupPurchaseOrderLine(UUID.fromString(purchaseOrderId), ctx)
        .onSuccess(purchase -> result.put("orderType", purchase.getString("orderType", "Ongoing")))
        .mapEmpty();
  }

  /**
   * Resolve an agreement's order line reference to its currency, funds and order number.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-orders/schemas/composite_po_line.json">
   * po line schema</a>
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-orders-storage/schemas/fund_distribution.json">
   * fund distribution</a>
   * @param poLineId PO line ID.
   * @param ctx Routing context.
   * @return PO line JSON object.
   */
  Future<JsonObject> lookupOrderLine(UUID poLineId, RoutingContext ctx) {
    String uri = "/orders/order-lines/" + poLineId;
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Retrieve the charges and subscription periods invoiced against an agreement's order line.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-invoice-storage/schemas/invoice_line.json">
   * invoice line schema</a>
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-invoice-storage/schemas/invoice_line_collection.json">
   * invoice lines response schema</a>
   * @param poLineId PO line ID.
   * @param ctx Routing context.
   * @return Invoice lines response.
   */
  Future<JsonObject> lookupInvoiceLines(UUID poLineId, RoutingContext ctx) {
    String uri = "/invoice-storage/invoice-lines" + LIMIT_ALL + "&query=poLineId%3D%3D" + poLineId
        + "%20AND%20invoiceLineStatus%3C%3ECancelled";
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Fetch the invoice number and dates needed to attribute a charge to a fiscal year.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-invoice-storage/schemas/invoice.json">invoice schema</a>
   * @param invoiceId invoice ID
   * @param ctx Routing context.
   * @return invoice response JSON object.
   */
  Future<JsonObject> lookupInvoice(UUID invoiceId, RoutingContext ctx) {
    String uri = "/invoice-storage/invoices/" + invoiceId;
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Find the budgets that identify the fiscal years associated with an order line's fund.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-finance/schemas/budget.json">budget schema</a>
   * @param fundId fund identifier.
   * @param ctx routing context.
   * @return budget collection.
   */
  Future<JsonObject> lookupBudgets(UUID fundId, RoutingContext ctx) {
    String uri = "/finance-storage/budgets" + LIMIT_ALL + "&query=fundId%3D%3D" + fundId;
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Resolve a budget's fiscal year to the date range used for matching invoices.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-finance/schemas/fiscal_year.json">
   * fiscal year schema</a>
   * @param id fiscal year UUID.
   * @param ctx Routing Context.
   * @return Fiscal year object.
   */
  Future<JsonObject> lookupFiscalYear(UUID id, RoutingContext ctx) {
    String uri = "/finance-storage/fiscal-years/" + id;
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Retrieve the encumbrance transaction for one share of an order line's funding.
   * @see <a
   * href="https://github.com/folio-org/acq-models/blob/master/mod-finance/schemas/transaction.json">
   * transaction schema</a>
   * @param id encumbrance identifier.
   * @param ctx Routing Context.
   * @return Transaction object.
   */
  Future<JsonObject> lookupTransaction(UUID id, RoutingContext ctx) {
    String uri = "/finance-storage/transactions/" + id;
    return getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Sum encumbrance transactions across the order line's fund distributions to record its
   * committed cost.
   */
  Future<Void> getEncumbrance(JsonArray fundDistribution, JsonObject result, RoutingContext ctx) {
    result.put("encumberedCost", 0.0);
    Future<Void> future = Future.succeededFuture();
    if (fundDistribution == null) {
      return future;
    }
    for (int i = 0; i < fundDistribution.size(); i++) {
      JsonObject fund = fundDistribution.getJsonObject(i);
      String encumbrance = fund.getString("encumbrance");
      if (encumbrance != null) {
        future = future.compose(x -> lookupTransaction(UUID.fromString(encumbrance), ctx)
            .map(transaction -> {
              result.put("encumberedCost",
                  result.getDouble("encumberedCost") + transaction.getDouble("amount"));
              return null;
            }));
      }
    }
    return future;
  }

  /**
   * Collect fiscal year ranges from the budgets of the order line's funds so invoices can be
   * assigned to accounting periods.
   */
  Future<Void> getAllFiscalYears(JsonObject poLine, JsonObject result, RoutingContext ctx) {
    Future<Void> future = Future.succeededFuture();
    JsonArray fundDistribution = poLine.getJsonArray("fundDistribution");
    JsonArray fiscalYears = new JsonArray();
    result.put("allFiscalYears", fiscalYears);
    if (fundDistribution == null) {
      return Future.succeededFuture();
    }
    for (int i = 0; i < fundDistribution.size(); i++) {
      // fundId is a required property
      UUID fundId = UUID.fromString(fundDistribution.getJsonObject(i).getString("fundId"));
      future = future.compose(x -> lookupBudgets(fundId, ctx)).compose(budgetCollection -> {
        Future<Void> future1 = Future.succeededFuture();
        JsonArray budgets = budgetCollection.getJsonArray("budgets");
        for (int j = 0; j < budgets.size(); j++) {
          JsonObject budget = budgets.getJsonObject(j);
          // fiscalYearId is a required property
          UUID fiscalYearId = UUID.fromString(budget.getString("fiscalYearId"));
          future1 = future1.compose(x -> lookupFiscalYear(fiscalYearId, ctx).map(fiscalYear -> {
            // periodStart, periodEnd are required properties
            fiscalYears.add(getRange(fiscalYear, "periodStart", "periodEnd"));
            return null;
          }));
        }
        return future1;
      });
    }
    return future;
  }

  /**
   * Record the invoice number and find the fiscal year containing the payment date, falling back
   * to the invoice date. Return {@code null} when no range matches.
   */
  Future<Integer> getFiscalYearIndex(UUID invoiceId, JsonObject result, RoutingContext ctx) {
    return lookupInvoice(invoiceId, ctx).compose(invoice -> {
      String date = invoice.getString("paymentDate");
      if (date == null) {
        date = invoice.getString("invoiceDate");
      }
      result.put("folioInvoiceNo", invoice.getString("folioInvoiceNo"));
      JsonArray fiscalYears = result.getJsonArray("allFiscalYears");
      LocalDate localDate = LocalDate.parse(date.substring(0, 10));
      for (int i = 0; i < fiscalYears.size(); i++) {
        String fiscalYear = fiscalYears.getString(i);
        if (fiscalYear != null) {
          DateRange d = new DateRange(fiscalYears.getString(i));
          if (d.includes(localDate)) {
            return Future.succeededFuture(i);
          }
        }
      }
      return Future.succeededFuture(null);
    });
  }

  /**
   * Combine order details, encumbrances and invoice lines into the costs and subscription periods
   * used to populate agreement entries.
   */
  Future<JsonObject> parsePoLine(JsonObject poLine, RoutingContext ctx) {
    JsonObject result = new JsonObject();
    result.put("invoicedCost", 0.0);
    JsonArray subscriptionPeriods = new JsonArray();
    result.put("subscriptionPeriods", subscriptionPeriods);
    JsonArray invoicedPeriods = new JsonArray();
    JsonArray fiscalYears = new JsonArray();
    result.put("fiscalYear", fiscalYears);
    result.put("invoicedPeriods", invoicedPeriods);
    JsonArray invoiceNumbers = new JsonArray();
    result.put("invoiceNumbers", invoiceNumbers);
    UUID poLineId = UUID.fromString(poLine.getString("poLineId"));
    return lookupOrderLine(poLineId, ctx).compose(orderLine -> {
      result.put("poLineNumber", orderLine.getString("poLineNumber"));
      JsonObject cost = orderLine.getJsonObject("cost");
      result.put("currency", cost.getString("currency"));
      return getOrderType(orderLine, ctx, result)
          .compose(x -> getEncumbrance(orderLine.getJsonArray("fundDistribution"), result, ctx))
          .compose(x -> getAllFiscalYears(orderLine, result, ctx))
          .compose(x -> lookupInvoiceLines(poLineId, ctx))
          .compose(invoiceResponse -> {
            JsonArray invoices = invoiceResponse.getJsonArray("invoiceLines");
            Future<Void> future = Future.succeededFuture();
            for (int j = 0; j < invoices.size(); j++) {
              JsonObject invoiceLine = invoices.getJsonObject(j);
              // invoiceId is a required property
              UUID invoiceId = UUID.fromString(invoiceLine.getString("invoiceId"));
              future = future.compose(x -> getFiscalYearIndex(invoiceId, result, ctx))
                  .compose(index -> {
                    String fiscalYear = index != null
                        ? result.getJsonArray("allFiscalYears").getString(index) : null;
                    Double thisTotal = invoiceLine.getDouble("total");
                    if (thisTotal != null) {
                      result.put("invoicedCost", thisTotal + result.getDouble("invoicedCost"));
                    }
                    String range = getRange(invoiceLine, "subscriptionStart", "subscriptionEnd");
                    if (range != null || fiscalYear != null) {
                      subscriptionPeriods.add(range);
                      invoicedPeriods.add(thisTotal != null ? thisTotal : 0.0);
                      fiscalYears.add(fiscalYear);
                      StringBuilder invoice = new StringBuilder();
                      String invoicePrefix = result.getString("folioInvoiceNo");
                      if (invoicePrefix != null) {
                        invoice.append(invoicePrefix);
                        invoice.append("-");
                      }
                      invoice.append(invoiceLine.getString("invoiceLineNumber"));
                      invoiceNumbers.add(invoice.toString());
                    }
                    return Future.succeededFuture();
                  });
            }
            return future.map(result);
          });
    });
  }

  /**
   * Build an inclusive date range for storage, using today for a missing end date. Return {@code
   * null} when the start date is absent.
   */
  static String getRange(JsonObject o, String startProp, String endProp) {
    String start = o.getString(startProp);
    String end = o.getString(endProp);
    // only one range for now..
    if (start != null) {
      return "[" + start + "," + (end != null ? end : "today") + "]";
    }
    return null;
  }

  /**
   * Select the first usable date range from the coverage periods supplied for an entitlement.
   */
  static String getRanges(JsonArray ar) {
    if (ar == null) {
      return null;
    }
    for (int i = 0; i < ar.size(); i++) {
      String range = getRange(ar.getJsonObject(i), "startDate", "endDate");
      if (range != null) {
        return range;
      }
    }
    return null;
  }

  /**
   * Remove the agreement's previous reporting entries before rebuilding them from current
   * entitlements and orders.
   */
  static Future<Void> clearAgreement(TenantPgPool pool, SqlConnection con, UUID agreementId) {
    return con.preparedQuery("DELETE FROM " + agreementEntriesTable(pool)
            + " WHERE agreementId = $1")
        .execute(Tuple.of(agreementId))
        .mapEmpty();
  }

  /**
   * Resolve an entitlement to a title or package and import its order lines. Keep entitlements
   * without orders and reject mixed currencies within a line.
   */
  Future<Void> populateAgreementLine(TenantPgPool pool, SqlConnection con,
      JsonObject agreementLine, UUID agreementId, RoutingContext ctx) {

    try {
      final UUID agreementLineId = UUID.fromString(agreementLine.getString("id"));
      JsonObject resourceObject = agreementLine.getJsonObject("resource");
      JsonObject underScoreObject = resourceObject.getJsonObject("_object");
      JsonArray coverage = resourceObject.getJsonArray("coverage");
      String coverageDateRanges = getRanges(coverage);
      final String resourceClass = resourceObject.getString("class");
      JsonObject titleInstance = null;
      if (!resourceClass.equals("org.olf.kb.Pkg")) {
        JsonObject pti = underScoreObject.getJsonObject("pti");
        titleInstance = pti.getJsonObject("titleInstance");
      }
      String type = titleInstance != null
          ? titleInstance.getJsonObject("publicationType").getString("value") : "package";
      UUID kbTitleId = titleInstance != null
          ? UUID.fromString(titleInstance.getString("id")) : null;
      UUID kbPackageId = titleInstance == null
          ? UUID.fromString(resourceObject.getString("id")) : null;
      String kbPackageName = titleInstance == null
          ? resourceObject.getString("name") : null;
      Future<Void> future = createTitleFromAgreement(pool, con, kbTitleId, ctx);
      if (kbPackageId != null) {
        future = future.compose(x -> createPackageFromAgreement(pool, con, kbPackageId,
            kbPackageName, ctx));
      }
      JsonArray poLines = agreementLine.getJsonArray("poLines");
      JsonObject currencyObj = new JsonObject();
      if (poLines.isEmpty()) {
        return future.compose(x -> insertAgreementLine(pool, con, agreementId, agreementLineId,
          coverageDateRanges, type, kbTitleId, kbPackageId));
      }
      for (int i = 0; i < poLines.size(); i++) {
        JsonObject poLine = poLines.getJsonObject(i);
        UUID poLineId = UUID.fromString(poLine.getString("poLineId"));
        future = future
            .compose(x -> parsePoLine(poLine, ctx))
            .compose(poResult -> {
              String currency = currencyObj.getString("currency");
              String newCurrency = poResult.getString("currency");
              if (currency != null && !currency.equals(newCurrency)) {
                return Future.failedFuture("Mixed currencies (" + currency + ", " + newCurrency
                    + ") in PO lines " + poLine.encodePrettily());
              }
              currencyObj.put("currency", newCurrency);
              return populateParsedPoLine(pool, con, agreementId, agreementLineId,
                  coverageDateRanges, type, kbTitleId, kbPackageId, poLineId, poResult);
            });
      }
      return future;
    } catch (Exception e) {
      log.error("Failed to decode agreementLine: {}", e.getMessage(), e);
      return Future.failedFuture("Failed to decode agreement line: " + e.getMessage());
    }
  }

  /**
   * Expand a parsed order line into an agreement entry for each recorded period, retaining a
   * single entry when no period was available.
   */
  private Future<Void> populateParsedPoLine(TenantPgPool pool, SqlConnection con, UUID agreementId,
      UUID agreementLineId, String coverageDateRanges, String type, UUID kbTitleId,
      UUID kbPackageId, UUID poLineId, JsonObject poResult) {

    JsonArray fiscalYears = poResult.getJsonArray("fiscalYear");
    JsonArray subscriptionPeriods = poResult.getJsonArray("subscriptionPeriods");
    JsonArray invoicedPeriods = poResult.getJsonArray("invoicedPeriods");
    JsonArray invoiceNumbers = poResult.getJsonArray("invoiceNumbers");
    if (subscriptionPeriods.isEmpty()) {
      return insertAgreementLine(pool, con, agreementId, agreementLineId,
          coverageDateRanges, type, kbTitleId, kbPackageId, poLineId, poResult,
          null, null, null, null);
    }
    Future<Void> future = Future.succeededFuture();
    for (int i = 0; i < subscriptionPeriods.size(); i++) {
      String subscriptionDateRange = subscriptionPeriods.getString(i);
      String fiscalYear = fiscalYears.getString(i);
      Double invoicedCost = invoicedPeriods.getDouble(i);
      String invoiceNumber = invoiceNumbers.getString(i);
      future = future.compose(x -> insertAgreementLine(pool, con, agreementId, agreementLineId,
          coverageDateRanges, type, kbTitleId, kbPackageId, poLineId, poResult,
          invoicedCost, invoiceNumber, fiscalYear, subscriptionDateRange));
    }
    return future;
  }

  /**
   * Store an entitlement without a purchase order so its titles remain available for usage
   * reporting.
   */
  private Future<Void> insertAgreementLine(TenantPgPool pool, SqlConnection con, UUID agreementId,
      UUID agreementLineId, String coverageDateRanges, String type, UUID kbTitleId,
      UUID kbPackageId) {

    UUID id = UUID.randomUUID();
    return con.preparedQuery(
            "INSERT INTO " + agreementEntriesTable(pool)
                + "(id, kbTitleId, kbPackageId, type, agreementId, agreementLineId,"
                + " coverageDateRanges)"
                + " VALUES($1, $2, $3, $4, $5, $6, $7)")
        .execute(Tuple.of(id, kbTitleId, kbPackageId, type, agreementId, agreementLineId,
            coverageDateRanges))
        .mapEmpty();
  }

  /**
   * Store an entitlement with its order details and any invoice, fiscal year and subscription
   * period used to calculate cost per use.
   */
  private Future<Void> insertAgreementLine(TenantPgPool pool, SqlConnection con, UUID agreementId,
      UUID agreementLineId, String coverageDateRanges, String type, UUID kbTitleId,
      UUID kbPackageId, UUID poLineId, JsonObject poResult, Number invoicedCost,
      String invoiceNumber, String fiscalYearRange, String subscriptionDateRange) {

    UUID id = UUID.randomUUID();
    String orderType = poResult.getString("orderType");
    Double encumberedCost = poResult.getDouble("encumberedCost");
    String poLineNumber = poResult.getString("poLineNumber");
    return con.preparedQuery(
                    "INSERT INTO " + agreementEntriesTable(pool)
                        + "(id, kbTitleId, kbPackageId, type,"
                        + " agreementId, agreementLineId, poLineId,"
                        + " encumberedCost, invoicedCost,"
                        + " fiscalYearRange, subscriptionDateRange,"
                        + " coverageDateRanges, orderType,"
                        + " invoiceNumber,poLineNumber) VALUES"
                        + " ($1, $2, $3, $4, $5, $6, $7, $8, $9,"
                        + " $10, $11, $12, $13, $14, $15)")
                .execute(Tuple.of(id, kbTitleId, kbPackageId, type,
                    agreementId, agreementLineId, poLineId, encumberedCost, invoicedCost,
                    fiscalYearRange, subscriptionDateRange, coverageDateRanges, orderType,
                    invoiceNumber, poLineNumber))
                .mapEmpty();
  }

  /**
   * Rebuild an agreement's reporting entries in a transaction and track the refresh status. Return
   * the source line count or {@code null} if the agreement does not exist.
   */
  Future<Integer> populateAgreement(Vertx vertx, RoutingContext ctx) {
    ValidatedRequest request = ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    final String agreementIdStr = request.getBody().getJsonObject().getString("agreementId");
    if (agreementIdStr == null) {
      return Future.failedFuture("Missing agreementId property");
    }
    final UUID agreementId = UUID.fromString(agreementIdStr);
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    return pool.getConnection().compose(con -> con.begin()
        .compose(tx ->
            agreementExists(ctx, agreementId)
                .compose(exists -> {
                  if (!exists) {
                    return Future.succeededFuture(null);
                  }
                  // expand agreement to get agreement lines, now that we know the ID is good.
                  // the call below returns 500 with a stacktrace if agreement ID is no good.
                  // example: /erm/entitlements?filters=owner%3D3b6623de-de39-4b43-abbc-998bed892025
                  String uri = "/erm/entitlements?filters=owner%3D" + agreementId;
                  return populateStatus(pool, agreementId, true)
                      .compose(x -> clearAgreement(pool, con, agreementId))
                      .compose(x -> ermFetch(ctx, uri))
                      .compose(items -> {
                        Future<Void> future = Future.succeededFuture();
                        for (int i = 0; i < items.size(); i++) {
                          JsonObject agreementLine = items.getJsonObject(i);
                          future = future.compose(v ->
                              populateAgreementLine(pool, con, agreementLine, agreementId, ctx));
                        }
                        return future.compose(x -> tx.commit()).map(items.size());
                      })
                      .eventually(() -> populateStatus(pool, agreementId, false));
                })
        )
        .eventually(con::close)
    );
  }

  /**
   * Record whether an agreement refresh is active and when its status last changed so clients can
   * monitor the import.
   */
  Future<Void> populateStatus(TenantPgPool pool, UUID agreementId, boolean active) {
    log.info("populateStatus begin");
    JsonObject status = new JsonObject()
        .put("id", agreementId.toString())
        .put("lastUpdated", LocalDateTime.now(ZoneOffset.UTC).toString())
        .put("active", active);
    return pool.execute("INSERT INTO " + statusTable(pool)
            + "(id, status) VALUES($1, $2) ON CONFLICT(id) DO UPDATE SET status = $2",
        Tuple.of(agreementId, status)).mapEmpty();
  }

  /**
   * Handle an agreement refresh request and report the number of source lines processed or a
   * missing agreement.
   */
  Future<Void> postFromAgreement(Vertx vertx, RoutingContext ctx) {
    return populateAgreement(vertx, ctx)
        .compose(linesCreated -> {
          if (linesCreated == null) {
            failHandler(404, ctx, "Not found");
            return Future.succeededFuture();
          }
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", "application/json");
          ctx.response().end(new JsonObject().put("reportLinesCreated", linesCreated).encode());
          return Future.succeededFuture();
        });
  }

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
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    Format format = getFormat(ctx, Format.ALL);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));

    return getUseOverTime(pool, format, includeOA, agreementId, accessCountPeriod,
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
  Future<String> getUseOverTime(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end, boolean csv,
      boolean full) {

    return getUseOverTime(pool, format, includeOA, agreementId,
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
  Future<JsonObject> getUseOverTime(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end) {

    Periods periods = new Periods(start, end, accessCountPeriod);
    long t1 = System.nanoTime();
    return getTitles(pool, format, includeOA, agreementId, periods,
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
  Future<String> getReqsByDateOfUse(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod,
      String start, String end, String yopInterval, boolean csv, boolean full) {

    return getReqsByDateOfUse(pool, format, includeOA, agreementId,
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
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    Format format = getFormat(ctx, Format.JOURNAL);
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");
    String yopInterval = ctx.request().params().get("yopInterval");
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));

    return getReqsByDateOfUse(pool, format, includeOA, agreementId,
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
  Future<JsonObject> getReqsByDateOfUse(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end, String yopInterval) {

    Periods usePeriods = new Periods(start, end, accessCountPeriod);
    int pubPeriodsInMonths = yopInterval == null || "auto".equals(yopInterval)
        ? 12 : Periods.getPeriodInMonths(yopInterval);
    return getTitles(pool, format, includeOA, agreementId, usePeriods,
        "title, publicationDate, openAccess")
        .map(rowSet -> ReqsByDateOfUse.titlesToJsonObject(rowSet, agreementId,
            usePeriods, pubPeriodsInMonths));
  }

  /**
   * Read the publication and usage intervals for a publication-year request and send the resulting
   * report.
   */
  Future<Void> getReqsByPubYear(Vertx vertx, RoutingContext ctx) {
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    Format format = getFormat(ctx, Format.JOURNAL);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");
    String periodOfUse = ctx.request().params().get("periodOfUse");

    return getReqsByPubYear(pool, format, includeOA, agreementId,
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
  Future<String> getReqsByPubYear(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end,
      String periodOfUse, boolean csv, boolean full) {

    return getReqsByPubYear(pool, format, includeOA, agreementId,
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
  Future<JsonObject> getReqsByPubYear(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end, String periodOfUse) {

    Periods usePeriods = new Periods(start, end, periodOfUse);
    int pubPeriodsInMonths = accessCountPeriod == null || "auto".equals(accessCountPeriod)
        ? 12 : Periods.getPeriodInMonths(accessCountPeriod);

    return getTitles(pool, format, includeOA, agreementId, usePeriods,
        "title, usageDateRange, openAccess")
        .map(rowSet -> ReqsByPubYear.titlesToJsonObject(rowSet, agreementId,
            usePeriods, pubPeriodsInMonths));
  }

  /**
   * Select titles covered directly or through packages, including titles without usage. Add
   * matching usage in the requested periods and order the rows for the calling report.
   */
  static Future<RowSet<Row>> getTitles(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, Periods usePeriods, String orderBy) {

    String sql = "SELECT title_entries.kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " NULL AS publicationDate, NULL AS usageDateRange,"
        + " NULL AS uniqueAccessCount, NULL AS totalAccessCount, TRUE AS openAccess"
        + " FROM " + agreementEntriesTable(pool)
        + " LEFT JOIN " + packageEntriesTable(pool) + " USING (kbPackageId)"
        + " JOIN " + titleEntriesTable(pool) + " ON"
        + " title_entries.kbTitleId = agreement_entries.kbTitleId OR"
        + " title_entries.kbTitleId = package_entries.kbTitleId"
        + " WHERE agreementId = $1"
        + format.filter()
        + " UNION "
        + "SELECT title_entries.kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " publicationDate, usageDateRange, uniqueAccessCount, totalAccessCount, openAccess"
        + " FROM " + agreementEntriesTable(pool)
        + " LEFT JOIN " + packageEntriesTable(pool) + " USING (kbPackageId)"
        + " JOIN " + titleEntriesTable(pool) + " ON"
        + " title_entries.kbTitleId = agreement_entries.kbTitleId OR"
        + " title_entries.kbTitleId = package_entries.kbTitleId"
        + " JOIN " + titleDataTable(pool) + " ON titleEntryId = title_entries.id"
        + " WHERE agreementId = $1"
        + format.filter()
        + "   AND daterange($2, $3) @> lower(usageDateRange)"
        +  (includeOA ? "" : " AND NOT openAccess")
        + " ORDER BY " + orderBy;

    return pool.execute(sql, Tuple.of(agreementId, usePeriods.startDate, usePeriods.endDate));
  }

  /**
   * Combine subscribed titles and their costs with eligible usage for the requested periods,
   * retaining subscriptions with no matching requests.
   */
  static Future<RowSet<Row>> getTitlesCost(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, Periods usePeriods) {

    String sql = "SELECT "
        + " title_entries.kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " NULL AS publicationDate, NULL AS usageDateRange,"
        + " NULL AS uniqueAccessCount, NULL AS totalAccessCount, TRUE AS openAccess,"
        + " orderType, poLineNumber, invoiceNumbers,"
        + " fiscalYearRange, subscriptionDateRange,"
        + " encumberedCost, invoicedCost"
        + " FROM " + subscriptionCostsView(pool) + " AS agreement_entries"
        + " LEFT JOIN " + packageEntriesTable(pool) + " USING (kbPackageId)"
        + " JOIN " + titleEntriesTable(pool) + " ON"
        + " title_entries.kbTitleId = agreement_entries.kbTitleId OR"
        + " title_entries.kbTitleId = package_entries.kbTitleId"
        + " WHERE agreementId = $1"
        + format.filter()
        + " UNION"
        + " SELECT "
        + " title_entries.kbTitleId AS kbId, kbTitleName AS title,"
        + " kbPackageId, kbPackageName, printISSN, onlineISSN, ISBN,"
        + " publicationDate, usageDateRange, uniqueAccessCount, totalAccessCount, openAccess,"
        + " orderType, poLineNumber, invoiceNumbers,"
        + " fiscalYearRange, subscriptionDateRange,"
        + " encumberedCost, invoicedCost"
        + " FROM " + subscriptionCostsView(pool) + " AS agreement_entries "
        + " LEFT JOIN " + packageEntriesTable(pool) + " USING (kbPackageId)"
        + " JOIN " + titleEntriesTable(pool) + " ON"
        + " title_entries.kbTitleId = agreement_entries.kbTitleId OR"
        + " title_entries.kbTitleId = package_entries.kbTitleId"
        + " JOIN " + titleDataTable(pool) + " ON titleEntryId = title_entries.id"
        + " WHERE agreementId = $1"
        + format.filter()
        + "   AND daterange($2, $3) @> lower(usageDateRange)"
        +  (includeOA ? "" : " AND NOT openAccess");

    return pool.execute(sql + " ORDER BY title, publicationDate, openAccess, usageDateRange",
            Tuple.of(agreementId, usePeriods.startDate, usePeriods.endDate));
  }

  /**
   * Calculate cost per use from the agreement's subscription costs and request counts for the
   * selected reporting periods.
   */
  Future<JsonObject> costPerUse(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end) {

    Periods periods = new Periods(start, end, accessCountPeriod);
    long t1 = System.nanoTime();
    return getTitlesCost(pool, format, includeOA, agreementId, periods)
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
  Future<String> getCostPerUse(TenantPgPool pool, Format format, boolean includeOA,
      String agreementId, String accessCountPeriod, String start, String end,
      boolean csv, boolean full) {

    return costPerUse(pool, format, includeOA, agreementId, accessCountPeriod, start, end)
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
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    Format format = getFormat(ctx, Format.ALL);
    boolean csv = "true".equalsIgnoreCase(ctx.request().params().get("csv"));
    boolean full = !"false".equalsIgnoreCase(ctx.request().params().get("full"));
    boolean includeOA = "true".equalsIgnoreCase(ctx.request().params().get("includeOA"));
    String agreementId = ctx.request().params().get("agreementId");
    String accessCountPeriod = ctx.request().params().get("accessCountPeriod");
    String start = ctx.request().params().get("startDate");
    String end = ctx.request().params().get("endDate");

    return getCostPerUse(pool, format, includeOA, agreementId, accessCountPeriod,
        start, end, csv, full)
        .map(res -> {
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", csv ? "text/csv" : "application/json");
          ctx.response().end(res);
          return null;
        });
  }

  /**
   * Return the agreement's latest refresh status or HTTP 404 if no status has been recorded.
   */
  Future<Void> getReportStatus(Vertx vertx, RoutingContext ctx) {
    TenantPgPool pool = TenantPgPool.pool(vertx, TenantUtil.tenant(ctx));
    UUID id = UUID.fromString(ctx.request().getParam("id"));
    return pool.execute("SELECT status from " + statusTable(pool) + " WHERE id = $1",
            Tuple.of(id))
        .map(rowSet -> {
          RowIterator<Row> iterator = rowSet.iterator();
          if (!iterator.hasNext()) {
            ctx.response().setStatusCode(404);
            ctx.response().end("No status found for id " + id);
            return null;
          }
          ctx.response().setStatusCode(200);
          ctx.response().putHeader("Content-Type", "application/json");
          ctx.response().end(iterator.next().getJsonObject("status").encodePrettily());
          return null;
        });
  }

  /**
   * Register the title search with its own parameter checks, applying OpenAPI defaults and the
   * shared error handling.
   */
  private void addNoValidate(RouterBuilder routerBuilder,
                             Function<RoutingContext, Future<Void>> function) {
    routerBuilder.getRoute("getReportTitles").setDoValidation(false)
        .addHandler(ctx -> {
          try {
            getParameterDefaults(ctx);
            function.apply(ctx)
                .onFailure(cause -> failHandler(ctx, cause));
          } catch (Throwable t) {
            failHandler(ctx, t);
          }
        }).addFailureHandler(EusageReportsApi::failHandler);
  }

  /**
   * Register a validated reporting operation with parameter defaults and shared handling of
   * synchronous and asynchronous failures.
   */
  private void add(RouterBuilder routerBuilder, String operationId,
      Function<RoutingContext, Future<Void>> function) {

    routerBuilder.getRoute(operationId).setDoValidation(true)
        .addHandler(ctx -> {
          getParameterDefaults(ctx);
          try {
            function.apply(ctx)
                .onFailure(cause -> failHandler(ctx, cause));
          } catch (Throwable t) {
            failHandler(ctx, t);
          }
        }).addFailureHandler(EusageReportsApi::failHandler);
  }

  /**
   * Bind the OpenAPI operations to the import, title management, status and statistical report
   * handlers.
   */
  @Override
  public Future<Router> createRouter(Vertx vertx) {
    return OpenAPIContract.from(vertx, "openapi/eusage-reports-1.0.yaml")
        .map(contract -> {
          RouterBuilder routerBuilder = RouterBuilder.create(vertx, contract);
          addNoValidate(routerBuilder, ctx -> getReportTitles(vertx, ctx));
          add(routerBuilder, "postReportTitles", ctx -> postReportTitles(vertx, ctx));
          add(routerBuilder, "getReportPackages", ctx -> getReportPackages(vertx, ctx));
          add(routerBuilder, "postFromCounter", ctx -> postFromCounter(vertx, ctx));
          add(routerBuilder, "getTitleData", ctx -> getTitleData(vertx, ctx));
          add(routerBuilder, "getReportData", ctx -> getReportData(vertx, ctx));
          add(routerBuilder, "postFromAgreement", ctx -> postFromAgreement(vertx, ctx));
          add(routerBuilder, "getUseOverTime", ctx -> getUseOverTime(vertx, ctx));
          add(routerBuilder, "getReqsByDateOfUse", ctx -> getReqsByDateOfUse(vertx, ctx));
          add(routerBuilder, "getReqsByPubYear", ctx -> getReqsByPubYear(vertx, ctx));
          add(routerBuilder, "getCostPerUse", ctx -> getCostPerUse(vertx, ctx));
          add(routerBuilder, "getReportStatus", ctx -> getReportStatus(vertx, ctx));
          return routerBuilder.createRouter();
        });
  }

  /**
   * Prepare the tenant's reporting tables, indexes and subscription cost view on installation or
   * upgrade. Leave the data in place when the module is disabled.
   */
  @Override
  public Future<Void> postInit(Vertx vertx, String tenant, JsonObject tenantAttributes) {
    if (!tenantAttributes.containsKey("module_to")) {
      return Future.succeededFuture(); // doing nothing for disable
    }
    TenantPgPool pool = TenantPgPool.pool(vertx, tenant);
    return pool.execute(List.of(
        "SET search_path TO " + pool.getSchema(),
        "CREATE TABLE IF NOT EXISTS " + titleEntriesTable(pool) + " ( "
            + "id UUID PRIMARY KEY, "
            + "counterReportTitle text UNIQUE, "
            + "kbTitleName text, "
            + "kbTitleId UUID, "
            + "kbManualMatch boolean, "
            + "printISSN text, "
            + "onlineISSN text, "
            + "ISBN text, "
            + "DOI text, "
            + "publicationType text"
            + ")",
        "CREATE INDEX IF NOT EXISTS title_entries_kbTitleId ON "
            + titleEntriesTable(pool) + " USING btree(kbTitleId)",
        "CREATE INDEX IF NOT EXISTS title_entries_counterReportTitle ON "
            + titleEntriesTable(pool) + " USING btree(counterReportTitle)",
        "CREATE INDEX IF NOT EXISTS title_entries_counterReportTitle_ft ON "
            + titleEntriesTable(pool) + " USING GIN(to_tsvector('simple', counterReportTitle))",
        "CREATE INDEX IF NOT EXISTS title_entries_kbTitleName ON "
            + titleEntriesTable(pool) + " USING btree(kbTitleName)",
        "CREATE TABLE IF NOT EXISTS " + packageEntriesTable(pool) + " ( "
            + "kbPackageId UUID, "
            + "kbPackageName text, "
            + "kbTitleId UUID "
            + ")",
        "CREATE INDEX IF NOT EXISTS package_entries_kbTitleId ON "
            + packageEntriesTable(pool) + " USING btree(kbTitleId)",
        "CREATE INDEX IF NOT EXISTS package_entries_kbPackageId ON "
            + packageEntriesTable(pool) + " USING btree(kbPackageId)",
        "CREATE INDEX IF NOT EXISTS package_entries_kbPackageName_ft ON "
            + packageEntriesTable(pool) + " USING GIN(to_tsvector('simple', kbPackageName))",
        "CREATE TABLE IF NOT EXISTS " + titleDataTable(pool) + " ( "
            + "id UUID PRIMARY KEY, "
            + "titleEntryId UUID, "
            + "counterReportId UUID, "
            + "counterReportTitle text, "
            + "providerId UUID, "
            + "publicationDate date, "
            + "usageDateRange daterange,"
            + "uniqueAccessCount integer, "
            + "totalAccessCount integer, "
            + "openAccess boolean NOT NULL"
            + ")",
        "CREATE INDEX IF NOT EXISTS title_data_entries_titleEntryId ON "
            + titleDataTable(pool) + " USING btree(titleEntryId)",
        "CREATE INDEX IF NOT EXISTS title_data_entries_counterReportId ON "
            + titleDataTable(pool) + " USING btree(counterReportId)",
        "CREATE INDEX IF NOT EXISTS title_data_entries_providerId ON "
            + titleDataTable(pool) + " USING btree(providerId)",
        "CREATE TABLE IF NOT EXISTS " + agreementEntriesTable(pool) + " ( "
            + "id UUID PRIMARY KEY, "
            + "kbTitleId UUID, "
            + "kbPackageId UUID, "
            + "type text, "
            + "agreementId UUID, "
            + "agreementLineId UUID, "
            + "poLineId UUID, "
            + "encumberedCost numeric(20, 8), "
            + "invoicedCost numeric(20, 8), "
            + "fiscalYearRange daterange, "
            + "subscriptionDateRange daterange, "
            + "coverageDateRanges daterange,"
            + "orderType text,"
            + "invoiceNumber text,"
            + "poLineNumber text"
            + ")",
        "CREATE INDEX IF NOT EXISTS agreement_entries_agreementId ON "
            + agreementEntriesTable(pool) + " USING btree(agreementId)",
        "CREATE INDEX IF NOT EXISTS agreement_entries_kbTitleId ON "
            + agreementEntriesTable(pool) + " USING btree(kbTitleId)",
        "CREATE INDEX IF NOT EXISTS agreement_entries_kbPackageId ON "
            + agreementEntriesTable(pool) + " USING btree(kbPackageId)",
        "CREATE TABLE IF NOT EXISTS " + statusTable(pool) + " ( "
            + "id UUID PRIMARY KEY, "
            + "status json"
            + ")",
        "DROP VIEW IF EXISTS " + subscriptionCostsView(pool),
        "CREATE VIEW " + subscriptionCostsView(pool) + " AS\n"
            + "SELECT kbtitleid,\n"
            + "       kbpackageid,\n"
            + "       type,\n"
            + "       agreementid,\n"
            + "       agreementlineid,\n"
            + "       coveragedateranges,\n"
            + "       ordertype,\n"
            + "       date_part('year', lower(subscriptiondaterange)) AS year,\n"
            + "       TRANSLATE(CAST(range_agg(subscriptiondaterange) AS TEXT),'{}','') "
            + "                                                       AS subscriptiondaterange,\n"
            + "       TRANSLATE(CAST(range_agg(fiscalyearrange) AS TEXT),'{}','') "
            + "                                                       AS fiscalyearrange,\n"
            + "       string_agg(DISTINCT polinenumber, '/') AS poLineNumber,\n"
            + "       string_agg(DISTINCT invoicenumber, '/') AS invoicenumbers,\n"
            + "       sum(invoicedcost) AS invoicedcost,\n"
            + "       sum(encumberedcost) AS encumberedcost\n"
            // Uncertain if same invoice could be inserted into table multiple times.
            // Ensuring uniqueness.
            + "FROM (SELECT DISTINCT kbtitleid,\n"
            + "                kbpackageid,\n"
            + "                type,\n"
            + "                agreementid,\n"
            + "                agreementlineid,\n"
            + "                fiscalyearrange,\n"
            + "                subscriptiondaterange,\n"
            + "                coveragedateranges,\n"
            + "                ordertype,\n"
            + "                polinenumber,\n"
            + "                invoicenumber,\n"
            + "                invoicedcost,\n"
            + "                encumberedcost\n"
            + "      FROM " + agreementEntriesTable(pool) + ")\n"
            + "GROUP BY kbtitleid,\n"
            + "         kbpackageid,\n"
            + "         type,\n"
            + "         agreementid,\n"
            + "         agreementlineid,\n"
            + "         year,\n"
            + "         coveragedateranges,\n"
            + "         ordertype",
        "CREATE OR REPLACE FUNCTION " + pool.getSchema() + ".floor_months(date, integer)"
            + " RETURNS date AS $$\n"
            + "-- floor_months(date, n) returns the start of the period date belongs to,\n"
            + "-- periods are n months long. Examples:\n"
            + "-- Begin of quarter (3 months): floor_months('2019-05-17', 3) = '2019-04-01'.\n"
            + "-- Begin of decade (10 years): floor_months('2019-05-17', 120) = '2010-01-01'.\n"
            + "  SELECT make_date(GREATEST(1, m / 12), m % 12 + 1, 1)\n"
            + "  FROM (SELECT ((12 * extract(year FROM $1)::integer\n"
            + "                 + extract(month FROM $1)::integer - 1) / $2) * $2) AS x(m)\n"
            + "$$ LANGUAGE SQL IMMUTABLE STRICT"
    ));
  }

}
