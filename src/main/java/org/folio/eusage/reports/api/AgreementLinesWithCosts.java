package org.folio.eusage.reports.api;

import static org.folio.eusage.reports.api.EusageReportsApi.LIMIT_ALL;

import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;
import io.vertx.ext.web.client.HttpResponse;
import io.vertx.ext.web.openapi.router.RouterBuilder;
import io.vertx.openapi.validation.ValidatedRequest;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.Tuple;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Imports agreement lines into the reporting database, linking titles and packages
 * to purchase orders, invoices, and fiscal years.
 */
public class AgreementLinesWithCosts {

  EusageReportsApi api;
  private static final Logger log = LogManager.getLogger(AgreementLinesWithCosts.class);


  public AgreementLinesWithCosts(EusageReportsApi api) {
    this.api = api;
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
    EusageDb euDb = EusageDb.instance(vertx, ctx);
    return agreementExists(ctx, agreementId)
                .compose(exists -> {
                  if (!exists) {
                    return Future.succeededFuture(null);
                  }
                  // expand agreement to get agreement lines, now that we know the ID is good.
                  // the call below returns 500 with a stacktrace if agreement ID is no good.
                  // example: /erm/entitlements?filters=owner%3D3b6623de-de39-4b43-abbc-998bed892025
                  String uri = "/erm/entitlements?filters=owner%3D" + agreementId;
                  return populateStatus(euDb, agreementId, true)
                      .compose(na -> euDb.getOrMakeConnection())
                      .compose(connection -> connection.begin()
                          .compose(tx -> clearAgreement(euDb, agreementId)
                          .compose(na -> ermFetch(ctx, uri))
                          .compose(items -> {
                            Future<Void> future = Future.succeededFuture();
                            for (int i = 0; i < items.size(); i++) {
                              JsonObject agreementLine = items.getJsonObject(i);
                              future = future.compose(na ->
                                  populateAgreementLine(euDb, agreementLine, agreementId, ctx));
                            }
                            return future.compose(na -> tx.commit()).map(items.size());
                          })))
                          .eventually(euDb::closeConnection)
                          .eventually(() -> populateStatus(euDb, agreementId, false));
                });
  }

  /**
   * Record whether an agreement refresh is active and when its status last changed so clients can
   * monitor the import.
   */
  Future<Void> populateStatus(EusageDb euDb, UUID agreementId, boolean active) {
    log.info("populateStatus begin");
    JsonObject status = new JsonObject()
        .put("id", agreementId.toString())
        .put("lastUpdated", LocalDateTime.now(ZoneOffset.UTC).toString())
        .put("active", active);
    return euDb.execute("INSERT INTO " + euDb.statusTable()
            + "(id, status) VALUES($1, $2) ON CONFLICT(id) DO UPDATE SET status = $2",
        Tuple.of(agreementId, status)).mapEmpty();
  }

  /**
   * Check that the source agreement exists before replacing its local reporting data.
   */
  Future<Boolean> agreementExists(RoutingContext ctx, UUID agreementId) {
    final String uri = "/erm/sas/" + agreementId;
    return api.getRequestSend(ctx, uri, 404)
        .map(res -> res.statusCode() != 404);
  }

  /**
   * Remove the agreement's previous reporting entries before rebuilding them from current
   * entitlements and orders.
   */
  static Future<Void> clearAgreement(EusageDb euDb, UUID agreementId) {
    return euDb.connection().preparedQuery("DELETE FROM " + euDb.subscriptionCostsTable()
            + " WHERE agreementId = $1")
        .execute(Tuple.of(agreementId))
        .mapEmpty();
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
   * Fetch a title by its known ERM ID to complete the local record for an agreement entitlement.
   */
  Future<Tuple> ermTitleLookup(RoutingContext ctx, UUID id) {
    String uri = "/erm/titles/" + id;
    return api.getRequestSend(ctx, uri)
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
    return api.getRequestSend(ctx, pageUri)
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
   * Ensure an entitled title has a local entry and publication type so it can appear in reports
   * even before any matching usage arrives.
   */
  Future<Void> upsertMatchEntries(EusageDb euDb,
                                  UUID kbTitleId, RoutingContext ctx) {

    if (kbTitleId == null) {
      return Future.succeededFuture();
    }
    return euDb.connection().preparedQuery("SELECT * FROM " + euDb.matchingTable()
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
              return euDb.connection().preparedQuery("INSERT INTO " + euDb.matchingTable()
                      + "(id, kbTitleName, kbTitleId, kbManualMatch, publicationType)"
                      + " VALUES ($1, $2, $3, $4, $5)")
                  .execute(Tuple.of(UUID.randomUUID(), kbTitleName, kbTitleId, false,
                      publicationType))
                  .mapEmpty();
            } else {
              return euDb.connection().preparedQuery("UPDATE " + euDb.matchingTable()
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
  Future<Void> recreatePackageMemberships(EusageDb db, UUID kbPackageId,
                                          String kbPackageName, RoutingContext ctx) {

    return ermPackageContentLookup(ctx, kbPackageId)
        .compose(list -> {
          Future<Void> future = db.connection().preparedQuery(
              "DELETE FROM " + db.packageMembershipTable()
              + " WHERE kbPackageId = $1").execute(Tuple.of(kbPackageId)).mapEmpty();
          for (UUID kbTitleId : list) {
            future = future.compose(na -> upsertMatchEntries(db, kbTitleId, ctx));
            future = future.compose(na ->
                db.connection().preparedQuery("INSERT INTO " + db.packageMembershipTable()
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
   * Resolve an entitlement to a title or package and import its order lines. Keep entitlements
   * without orders and reject mixed currencies within a line.
   */
  Future<Void> populateAgreementLine(EusageDb euDb, JsonObject agreementLine, UUID agreementId,
      RoutingContext ctx) {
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
      Future<Void> future = upsertMatchEntries(euDb, kbTitleId, ctx);
      if (kbPackageId != null) {
        future = future.compose(na -> recreatePackageMemberships(euDb, kbPackageId,
            kbPackageName, ctx));
      }
      AgreementLine line = new AgreementLine(agreementId, agreementLineId, coverageDateRanges,
          type, kbTitleId, kbPackageId);
      JsonArray poLines = agreementLine.getJsonArray("poLines");
      JsonObject currencyObj = new JsonObject();
      if (poLines.isEmpty()) {
        return future.compose(na -> insertAgreementEntry(euDb, line));
      }
      for (int i = 0; i < poLines.size(); i++) {
        JsonObject poLine = poLines.getJsonObject(i);
        future = future
            .compose(na -> calculatePoLineCosts(poLine, ctx))
            .compose(costs -> {
              String currency = currencyObj.getString("currency");
              String newCurrency = costs.currency();
              if (currency != null && !currency.equals(newCurrency)) {
                return Future.failedFuture("Mixed currencies (" + currency + ", " + newCurrency
                    + ") in PO lines " + poLine.encodePrettily());
              }
              currencyObj.put("currency", newCurrency);
              return createAgreementEntriesPerInvoiceLine(
                  euDb, line, costs);
            });
      }
      return future;
    } catch (Exception e) {
      log.error("Failed to decode agreementLine: {}", e.getMessage(), e);
      return Future.failedFuture("Failed to decode agreement line: " + e.getMessage());
    }
  }

  private record AgreementLine(UUID agreementId, UUID agreementLineId, String coverageDateRanges,
      String type, UUID kbTitleId, UUID kbPackageId) {
  }

  /**
   * Store an entitlement with its order details and any invoice, fiscal year and subscription
   * period used to calculate cost per use.
   */
  private Future<Void> insertAgreementEntry(EusageDb db, AgreementLine line,
      SubscriptionCosts costs, SubscriptionPeriod period) {
    UUID id = UUID.randomUUID();
    return db.connection().preparedQuery(
            "INSERT INTO " + db.subscriptionCostsTable()
                + "(id, kbTitleId, kbPackageId, type,"
                + " agreementId, agreementLineId, poLineId,"
                + " encumberedCost, invoicedCost,"
                + " fiscalYearRange, subscriptionDateRange,"
                + " coverageDateRanges, orderType,"
                + " invoiceNumber,poLineNumber) VALUES"
                + " ($1, $2, $3, $4, $5, $6, $7, $8, $9,"
                + " $10, $11, $12, $13, $14, $15)")
        .execute(Tuple.of(id, line.kbTitleId(), line.kbPackageId(), line.type(),
            line.agreementId(), line.agreementLineId(), costs.poLineId(), costs.encumberedCost(),
            period.invoicedCost(), period.fiscalYearRange(), period.subscriptionDateRange(),
            line.coverageDateRanges(), costs.orderType(), period.invoiceNumber(),
            costs.poLineNumber()))
        .mapEmpty();
  }

  /**
   * Store an entitlement without a purchase order so its titles remain available for usage
   * reporting.
   */
  private Future<Void> insertAgreementEntry(EusageDb db, AgreementLine line) {

    UUID id = UUID.randomUUID();
    return db.connection().preparedQuery(
            "INSERT INTO " + db.subscriptionCostsTable()
                + "(id, kbTitleId, kbPackageId, type, agreementId, agreementLineId,"
                + " coverageDateRanges)"
                + " VALUES($1, $2, $3, $4, $5, $6, $7)")
        .execute(Tuple.of(id, line.kbTitleId(), line.kbPackageId(), line.type(),
            line.agreementId(), line.agreementLineId(), line.coverageDateRanges()))
        .mapEmpty();
  }

  /**
   * Create one entry per invoice line with a subscription period or fiscal year. Keep one
   * entry for the PO line when no invoice line qualifies.
   */
  private Future<Void> createAgreementEntriesPerInvoiceLine(
      EusageDb db, AgreementLine line, SubscriptionCosts costs) {
    if (costs.periods().isEmpty()) {
      return insertAgreementEntry(db, line, costs, new SubscriptionPeriod(null, null, null, null));
    }
    Future<Void> future = Future.succeededFuture();
    for (SubscriptionPeriod period : costs.periods()) {
      future = future.compose(na -> insertAgreementEntry(db, line, costs, period));
    }
    return future;
  }

  record SubscriptionPeriod(String subscriptionDateRange, String fiscalYearRange,
      Double invoicedCost, String invoiceNumber) {
  }

  record SubscriptionCosts(UUID poLineId, String poLineNumber, String currency, String orderType,
      double encumberedCost, double invoicedCost, List<String> allFiscalYears,
      List<SubscriptionPeriod> periods) {
  }

  /**
   * Combine order details, encumbrances and invoice lines into the costs and subscription periods
   * used to populate agreement entries.
   */
  Future<SubscriptionCosts> calculatePoLineCosts(JsonObject poLine, RoutingContext ctx) {
    UUID poLineId = UUID.fromString(poLine.getString("poLineId"));
    return lookupOrderLine(poLineId, ctx).compose(orderLine -> {
      String number = orderLine.getString("poLineNumber");
      String currency = orderLine.getJsonObject("cost").getString("currency");
      JsonArray funds = orderLine.getJsonArray("fundDistribution");
      return getOrderType(orderLine, ctx).compose(orderType ->
          getEncumbrance(funds, ctx).compose(encumberedCost ->
              getAllFiscalYears(orderLine, ctx).compose(fiscalYears -> {
                List<SubscriptionPeriod> periods = new ArrayList<>();
                return lookupInvoiceLines(poLineId, ctx)
                    .compose(response -> collectPeriods(response.getJsonArray("invoiceLines"),
                        fiscalYears, periods, ctx))
                    .map(invoicedCosts -> new SubscriptionCosts(
                        poLineId, number, currency, orderType, encumberedCost, invoicedCosts,
                        fiscalYears, List.copyOf(periods)));
              })));
    });
  }

  /** Include undated invoices in the total even when they have no reportable period. */
  private Future<Double> collectPeriods(JsonArray invoices, List<String> fiscalYears,
      List<SubscriptionPeriod> periods, RoutingContext ctx) {
    Future<Double> total = Future.succeededFuture(0.0);
    for (int i = 0; i < invoices.size(); i++) {
      JsonObject invoiceLine = invoices.getJsonObject(i);
      UUID invoiceId = UUID.fromString(invoiceLine.getString("invoiceId"));
      total = total.compose(sum -> lookupInvoice(invoiceId, ctx).map(invoice -> {
        String fiscalYear = getFiscalYear(invoice, fiscalYears);
        String range = getRange(invoiceLine, "subscriptionStart", "subscriptionEnd");
        Double amount = invoiceLine.getDouble("total");
        if (range != null || fiscalYear != null) {
          String prefix = invoice.getString("folioInvoiceNo");
          String number = (prefix == null ? "" : prefix + "-")
              + invoiceLine.getString("invoiceLineNumber");
          periods.add(new SubscriptionPeriod(range, fiscalYear, amount == null ? 0.0 : amount,
              number));
        }
        return amount == null ? sum : sum + amount;
      }));
    }
    return total;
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
    return api.getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Record the purchase order type for cost reporting, defaulting to ongoing when unspecified.
   * @param poLine po line object.
   * @param ctx routing context.
   * @return purchase order type.
   */
  Future<String> getOrderType(JsonObject poLine, RoutingContext ctx) {
    String purchaseOrderId = poLine.getString("purchaseOrderId");
    if (purchaseOrderId == null) {
      return Future.succeededFuture("Ongoing");
    }
    return lookupPurchaseOrderLine(UUID.fromString(purchaseOrderId), ctx)
        .map(purchase -> purchase.getString("orderType", "Ongoing"));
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
    return api.getRequestSend(ctx, uri)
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
    return api.getRequestSend(ctx, uri)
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
    return api.getRequestSend(ctx, uri)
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
    return api.getRequestSend(ctx, uri)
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
    return api.getRequestSend(ctx, uri)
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
    return api.getRequestSend(ctx, uri)
        .map(HttpResponse::bodyAsJsonObject);
  }

  /**
   * Sum encumbrance transactions across the order line's fund distributions to record its
   * committed cost.
   */
  Future<Double> getEncumbrance(JsonArray fundDistribution, RoutingContext ctx) {
    Future<Double> future = Future.succeededFuture(0.0);
    if (fundDistribution == null) {
      return future;
    }
    for (int i = 0; i < fundDistribution.size(); i++) {
      JsonObject fund = fundDistribution.getJsonObject(i);
      String encumbrance = fund.getString("encumbrance");
      if (encumbrance != null) {
        future = future.compose(sum -> lookupTransaction(UUID.fromString(encumbrance), ctx)
            .map(transaction -> sum + transaction.getDouble("amount")));
      }
    }
    return future;
  }

  /**
   * Collect fiscal year ranges from the budgets of the order line's funds so invoices can be
   * assigned to accounting periods.
   */
  Future<List<String>> getAllFiscalYears(JsonObject poLine, RoutingContext ctx) {
    Future<Void> future = Future.succeededFuture();
    JsonArray fundDistribution = poLine.getJsonArray("fundDistribution");
    List<String> fiscalYears = new ArrayList<>();
    if (fundDistribution == null) {
      return Future.succeededFuture(List.of());
    }
    for (int i = 0; i < fundDistribution.size(); i++) {
      // fundId is a required property
      UUID fundId = UUID.fromString(fundDistribution.getJsonObject(i).getString("fundId"));
      future = future.compose(na -> lookupBudgets(fundId, ctx)).compose(budgetCollection -> {
        Future<Void> future1 = Future.succeededFuture();
        JsonArray budgets = budgetCollection.getJsonArray("budgets");
        for (int j = 0; j < budgets.size(); j++) {
          JsonObject budget = budgets.getJsonObject(j);
          // fiscalYearId is a required property
          UUID fiscalYearId = UUID.fromString(budget.getString("fiscalYearId"));
          future1 = future1.compose(na -> lookupFiscalYear(fiscalYearId, ctx).map(fiscalYear -> {
            // periodStart, periodEnd are required properties
            fiscalYears.add(getRange(fiscalYear, "periodStart", "periodEnd"));
            return null;
          }));
        }
        return future1;
      });
    }
    return future.map(Collections.unmodifiableList(fiscalYears));
  }

  /** Match the payment date, falling back to the invoice date, to the first fiscal year. */
  private static String getFiscalYear(JsonObject invoice, List<String> fiscalYears) {
    String date = invoice.getString("paymentDate");
    if (date == null) {
      date = invoice.getString("invoiceDate");
    }
    LocalDate localDate = LocalDate.parse(date.substring(0, 10));
    for (String fiscalYear : fiscalYears) {
      if (fiscalYear != null && new DateRange(fiscalYear).includes(localDate)) {
        return fiscalYear;
      }
    }
    return null;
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

}
