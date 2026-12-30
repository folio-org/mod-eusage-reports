package org.folio.eusage.reports.api;

import static org.junit.Assert.assertEquals;

import io.vertx.core.Future;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.web.RoutingContext;
import java.util.List;
import java.util.UUID;
import org.folio.eusage.reports.api.AgreementLinesWithCosts.SubscriptionPeriod;
import org.junit.Test;

public class AgreementLinesWithCostsTest {
  private final UUID id = UUID.randomUUID();
  private final JsonObject reference = new JsonObject().put("poLineId", id.toString());
  private final JsonObject order = new JsonObject().put("poLineNumber", "PO-1")
      .put("cost", new JsonObject().put("currency", "USD"));
  private final JsonArray invoices = new JsonArray();

  private final AgreementLinesWithCosts lines = new AgreementLinesWithCosts(null) {
    @Override
    Future<JsonObject> lookupOrderLine(UUID key, RoutingContext ctx) {
      return Future.succeededFuture(order);
    }

    @Override
    Future<JsonObject> lookupInvoiceLines(UUID key, RoutingContext ctx) {
      return Future.succeededFuture(new JsonObject().put("invoiceLines", invoices));
    }

    @Override
    Future<JsonObject> lookupPurchaseOrderLine(UUID key, RoutingContext ctx) {
      return Future.succeededFuture(new JsonObject().put("orderType", "One-Time"));
    }

    @Override
    Future<JsonObject> lookupTransaction(UUID key, RoutingContext ctx) {
      return Future.succeededFuture(new JsonObject().put("amount", 40.0));
    }

    @Override
    Future<JsonObject> lookupBudgets(UUID key, RoutingContext ctx) {
      return Future.succeededFuture(new JsonObject().put("budgets", new JsonArray()
          .add(new JsonObject().put("fiscalYearId", id.toString()))));
    }

    @Override
    Future<JsonObject> lookupFiscalYear(UUID key, RoutingContext ctx) {
      return Future.succeededFuture(new JsonObject().put("periodStart", "2024-01-01")
          .put("periodEnd", "2024-12-31"));
    }

    @Override
    Future<JsonObject> lookupInvoice(UUID key, RoutingContext ctx) {
      if (key.equals(id)) {
        return Future.succeededFuture(new JsonObject().put("paymentDate", "2024-06-01")
            .put("invoiceDate", "2023-12-31").put("folioInvoiceNo", "INV"));
      }
      return Future.succeededFuture(new JsonObject().put("invoiceDate", "2025-01-01"));
    }
  };

  @Test
  public void noFundsOrInvoices() {
    var costs = lines.calculatePoLineCosts(reference, null).toCompletionStage().toCompletableFuture().join();
    assertEquals(new AgreementLinesWithCosts.SubscriptionCosts(id, "PO-1", "USD", "Ongoing",
        0.0, 0.0, List.of(), List.of()), costs);
  }

  @Test
  public void invoicePeriodsAndTotal() {
    order.put("purchaseOrderId", id.toString()).put("fundDistribution", new JsonArray()
        .add(new JsonObject().put("fundId", id.toString()).put("encumbrance", id.toString())));
    UUID other = UUID.randomUUID();
    invoices.add(new JsonObject().put("invoiceId", id.toString()).put("total", 12.5)
        .put("invoiceLineNumber", "1"));
    invoices.add(new JsonObject().put("invoiceId", other.toString()).put("total", 5.0));
    invoices.add(new JsonObject().put("invoiceId", other.toString())
        .put("subscriptionStart", "2025-01-01").put("invoiceLineNumber", "3"));

    var costs = lines.calculatePoLineCosts(reference, null).toCompletionStage().toCompletableFuture().join();
    String year = "[2024-01-01,2024-12-31]";
    assertEquals(new AgreementLinesWithCosts.SubscriptionCosts(id, "PO-1", "USD", "One-Time",
        40.0, 17.5, List.of(year), List.of(
            new SubscriptionPeriod(null, year, 12.5, "INV-1"),
            new SubscriptionPeriod("[2025-01-01,today]", null, 0.0, "3"))), costs);
  }
}
