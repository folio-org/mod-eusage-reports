package org.folio.eusage.reports.api;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.client.HttpRequest;
import io.vertx.ext.web.client.HttpResponse;
import io.vertx.ext.web.client.WebClient;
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
import io.vertx.sqlclient.Tuple;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.tlib.RouterCreator;
import org.folio.tlib.TenantInitHooks;
import org.folio.tlib.postgres.PgCqlDefinition;
import org.folio.tlib.postgres.PgCqlQuery;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldAlwaysMatches;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldBoolean;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldText;
import org.folio.tlib.postgres.cqlfield.PgCqlFieldUuid;

// Define a constant instead of duplicating this literal
@java.lang.SuppressWarnings({"squid:S1192"})
public class EusageReportsApi implements RouterCreator, TenantInitHooks {
  private static final Logger log = LogManager.getLogger(EusageReportsApi.class);

  private final WebClient webClient;

  static final String LIMIT_ALL = "?limit=2147483647";

  public EusageReportsApi(WebClient webClient) {
    this.webClient = webClient;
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
          final UsageReports reports = new UsageReports();
          addNoValidate(routerBuilder, "getReportTitles", ctx -> getMatchingEntries(vertx, ctx));
          add(routerBuilder, "postReportTitles", ctx -> postMatchingEntries(vertx, ctx));
          add(routerBuilder, "getReportPackages", ctx -> getPackageMemberships(vertx, ctx));
          add(routerBuilder, "postFromCounter", ctx -> postFromCounter(vertx, ctx));
          add(routerBuilder, "getTitleData", ctx -> getTitleUsageData(vertx, ctx));
          add(routerBuilder, "getReportData", ctx -> getEntitlementsWithCosts(vertx, ctx));
          add(routerBuilder, "postFromAgreement", ctx -> postFromAgreement(vertx, ctx));
          add(routerBuilder, "getUseOverTime", ctx -> reports.getUseOverTime(vertx, ctx));
          add(routerBuilder, "getReqsByDateOfUse", ctx -> reports.getReqsByDateOfUse(vertx, ctx));
          add(routerBuilder, "getReqsByPubYear", ctx -> reports.getReqsByPubYear(vertx, ctx));
          add(routerBuilder, "getCostPerUse", ctx -> reports.getCostPerUse(vertx, ctx));
          add(routerBuilder, "getReportStatus", ctx -> getReportStatus(vertx, ctx));
          return routerBuilder.createRouter();
        });
  }

  static void failHandler(RoutingContext ctx) {
    Throwable t = ctx.failure();
    // both semantic errors and syntax errors are from same pile ... Choosing 400 over 422.
    int statusCode = t.getClass().getName().startsWith("io.vertx.ext.web.handler") ? 400 : 500;
    failHandler(statusCode, ctx,
        t.getCause() == null ? t.getMessage() : t.getCause().getMessage());
  }

  static void failHandler(int statusCode, RoutingContext ctx, Throwable e) {
    log.error(e.getMessage(), e);
    failHandler(statusCode, ctx, e.getMessage());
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
  static Future<Void> streamResult(RoutingContext ctx, EusageDb db,
      String query, String cnt, String property, List<String[]> facets,
      Function<Row, JsonObject> handler) {

    return db.connection().prepare(query)
        .compose(pq ->
            db.connection().begin().compose(tx -> {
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
              stream.endHandler(end -> db.connection().query(cnt).execute()
                  .onSuccess(cntRes -> resultFooter(ctx, cntRes, facets, null))
                  .onFailure(f -> {
                    log.error(f.getMessage(), f);
                    resultFooter(ctx, null, facets, f.getMessage());
                  })
                  .eventually(() -> tx.commit().eventually(db::closeConnection)));
              stream.exceptionHandler(e -> {
                log.error("stream error {}", e.getMessage(), e);
                resultFooter(ctx, null, facets, e.getMessage());
                tx.rollback().eventually(db::closeConnection);
              });
              return Future.succeededFuture();
            })
        );
  }

  /**
   * Serve a paginated collection from a single SQL source when the endpoint needs neither facets
   * nor duplicate elimination.
   */
  static Future<Void> streamResult(RoutingContext ctx, EusageDb db,
      String from, String orderByClause, String property,
      Function<Row, JsonObject> handler) {

    return streamResult(ctx, db, null, null, List.of(from), Collections.EMPTY_LIST,
        orderByClause, property, handler);
  }

  /**
   * Build the ordered page query and separate counts for all matching records and each requested
   * facet. Title searches can count distinct titles across multiple usage records.
   */
  static Future<Void> streamResult(RoutingContext ctx, EusageDb db,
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
          .append(") AS cnt")
          .append(pos);
      pos++;
    }
    log.info("cnt={}", countQuery.toString());
    return db.getOrMakeConnection()
        .compose(na -> streamResult(ctx, db, query, countQuery.toString(),
            property, facets, handler)
            .onFailure(x -> db.closeConnection()));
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
  Future<Void> getMatchingEntries(Vertx vertx, RoutingContext ctx) {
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
    final EusageDb db = EusageDb.instance(vertx, ctx);
    final String distinctCount = db.matchingTable() + ".id";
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
    fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, db));

    List<String[]> statusValues = new ArrayList<>();
    if (includeStatusFacet) {
      // add query for each status facet
      statusValues.add(new String[]{"status", "matched"});
      statusValues.add(new String[]{"status", "unmatched"});
      statusValues.add(new String[]{"status", "ignored"});

      pgCqlQuery = definition.parse(query, "kbTitleId = \"\"");
      fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, db));

      pgCqlQuery = definition.parse(query,
          "cql.allRecords = 1 NOT kbTitleId = \"\" AND kbManualMatch = false");
      fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, db));

      pgCqlQuery = definition.parse(query,
          "cql.allRecords = 1 NOT kbTitleId = \"\" AND kbManualMatch = true");
      fromList.add(getFromTitleDataForeignKey(pgCqlQuery, counterReportId, providerId, db));
    }
    return streamResult(ctx, db, distinctMain, distinctCount, fromList, statusValues,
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
      String providerId, EusageDb db) {

    String cqlWhere = pgCqlQuery.getWhereClause();
    String from = db.matchingTable();
    if (counterReportId != null) {
      from = from + " INNER JOIN " + db.usageTable()
          + " ON titleEntryId = " + db.matchingTable() + ".id"
          + " WHERE counterReportId = '" + UUID.fromString(counterReportId) + "'";
      if (cqlWhere != null) {
        from = from + " AND " + cqlWhere;
      }
    } else if (providerId != null) {
      from = from + " INNER JOIN " + db.usageTable()
          + " ON titleEntryId = " + db.matchingTable() + ".id"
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
  Future<Void> postMatchingEntries(Vertx vertx, RoutingContext ctx) {
    ValidatedRequest request = ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    return EusageDb.instanceConnect(vertx, ctx)
        .compose(cdb -> {
          Future<Object> future = Future.succeededFuture();
          final JsonArray titles = request.getBody().getJsonObject().getJsonArray("titles");
          for (int i = 0; i < titles.size(); i++) {
            final JsonObject titleEntry = titles.getJsonObject(i);
            UUID id = UUID.fromString(titleEntry.getString("id"));
            String kbTitleName = titleEntry.getString("kbTitleName");
            String kbTitleIdStr = titleEntry.getString("kbTitleId");
            Boolean kbManualMatch = titleEntry.getBoolean("kbManualMatch", true);
            future = future.compose(x ->
                cdb.connection().preparedQuery(
                    "UPDATE " + cdb.matchingTable()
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
              .eventually(cdb::closeConnection)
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
  Future<Void> getPackageMemberships(Vertx vertx, RoutingContext ctx) {
    PgCqlDefinition definition = PgCqlDefinition.create();
    definition.addField("kbPackageId", new PgCqlFieldUuid());
    definition.addField("kbPackageName", new PgCqlFieldText().withFullText());
    definition.addField("kbTitleId", new PgCqlFieldUuid());

    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String,RequestParameter> parameters = validatedRequest.getQuery();
    final EusageDb db = EusageDb.instance(vertx, ctx);

    PgCqlQuery pgCqlQuery = definition.parse(stringOrNull(parameters.get("query")));
    String cqlWhere = pgCqlQuery.getWhereClause();

    String from = db.packageMembershipTable();
    if (cqlWhere != null) {
      from = from + " WHERE " + cqlWhere;
    }
    return streamResult(ctx, db, from, pgCqlQuery.getOrderByClause(), "packages",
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
  Future<Void> getTitleUsageData(Vertx vertx, RoutingContext ctx) {
    final ValidatedRequest validatedRequest =
        ctx.get(RouterBuilder.KEY_META_DATA_VALIDATED_REQUEST);
    Map<String,RequestParameter> parameters = validatedRequest.getQuery();

    PgCqlDefinition definition = PgCqlDefinition.create();
    definition.addField("cql.allRecords", new PgCqlFieldAlwaysMatches());
    definition.addField("id", new PgCqlFieldUuid());
    definition.addField("counterReportId", new PgCqlFieldUuid());

    EusageDb db = EusageDb.instance(vertx, ctx);
    String from = db.usageTable();
    PgCqlQuery pgCqlQuery = definition.parse(stringOrNull(parameters.get("query")));
    String cqlWhere = pgCqlQuery.getWhereClause();
    if (cqlWhere != null) {
      from = from + " WHERE " + cqlWhere;
    }
    return streamResult(ctx, db, from, pgCqlQuery.getOrderByClause(), "data",
        EusageReportsApi::titleDataEntry);
  }

  static JsonObject titleDataEntry(Row row) {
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
    for (String field : List.of("counterRelease", "accessType", "accessMethod", "dataType")) {
      String value = row.getString(field.toLowerCase(java.util.Locale.ROOT));
      if (value != null) {
        obj.put(field, value);
      }
    }
    return obj;
  }

  /**
   * Handle a request to import COUNTER titles and usage, reporting a missing source report to the
   * caller.
   */
  Future<Void> postFromCounter(Vertx vertx, RoutingContext ctx) {
    return new CounterReports(this).populateCounterReportTitles(vertx, ctx)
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
   * Stream imported agreement entries so clients can inspect the entitlement, coverage and
   * purchase details used in cost reports.
   */
  Future<Void> getEntitlementsWithCosts(Vertx vertx, RoutingContext ctx) {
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

    EusageDb db = EusageDb.instance(vertx, ctx);
    String from = db.subscriptionCostsTable();
    PgCqlQuery pgCqlQuery = definition.parse(stringOrNull(parameters.get("query")));
    String cqlWhere = pgCqlQuery.getWhereClause();
    if (cqlWhere != null) {
      from = from + " WHERE " + cqlWhere;
    }

    return streamResult(ctx, db, from, pgCqlQuery.getOrderByClause(),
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
   * Handle an agreement refresh request and report the number of source lines processed or a
   * missing agreement.
   */
  Future<Void> postFromAgreement(Vertx vertx, RoutingContext ctx) {
    return new AgreementLinesWithCosts(this).populateAgreement(vertx, ctx)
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
   * Return the agreement's latest refresh status or HTTP 404 if no status has been recorded.
   */
  Future<Void> getReportStatus(Vertx vertx, RoutingContext ctx) {
    EusageDb db = EusageDb.instance(vertx, ctx);
    UUID id = UUID.fromString(ctx.request().getParam("id"));
    return db.execute("SELECT status from " + db.statusTable() + " WHERE id = $1",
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
  private void addNoValidate(RouterBuilder routerBuilder, String operationId,
                             Function<RoutingContext, Future<Void>> function) {
    routerBuilder.getRoute(operationId).setDoValidation(false)
        .addHandler(ctx -> {
          try {
            getParameterDefaults(ctx);
            function.apply(ctx)
                .onFailure(cause -> failHandler(400, ctx, cause));
          } catch (Throwable t) {
            failHandler(400, ctx, t);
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
                .onFailure(cause -> failHandler(400, ctx, cause));
          } catch (Throwable t) {
            failHandler(400, ctx, t);
          }
        }).addFailureHandler(EusageReportsApi::failHandler);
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
    return EusageDb.instance(vertx, tenant).initialise();
  }
}
