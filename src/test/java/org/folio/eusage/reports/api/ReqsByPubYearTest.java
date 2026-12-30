package org.folio.eusage.reports.api;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import java.time.LocalDate;
import java.util.UUID;
import java.util.function.Consumer;
import org.junit.Test;

public class ReqsByPubYearTest {

  @Test
  public void includesYearWithOnlyUniqueRequests() {
    assertCounts(report(0L, 4L), 0L, 4L);
  }

  @Test
  public void preservesUniqueRequestsWhenTotalIsNull() {
    assertCounts(report(null, 4L), 0L, 4L);
  }

  @Test
  public void preservesTotalRequestsWhenUniqueIsNull() {
    assertCounts(report(7L, null), 7L, 0L);
  }

  @Test
  public void excludesYearWithoutRequests() {
    assertEquals(new JsonArray(), report(0L, null).getJsonArray("accessCountPeriods"));
    assertEquals(new JsonArray(), report(null, null).getJsonArray("accessCountPeriods"));
  }

  private static JsonObject report(Long total, Long unique) {
    Row row = mock(Row.class);
    when(row.getUUID("kbid")).thenReturn(UUID.randomUUID());
    when(row.getString("accesstype")).thenReturn("Controlled");
    when(row.getLocalDate("publicationdate")).thenReturn(LocalDate.of(2020, 1, 1));
    when(row.getString("usagedaterange")).thenReturn("[2024-02-01,2024-02-29]");
    when(row.getLong("totalaccesscount")).thenReturn(total);
    when(row.getLong("uniqueaccesscount")).thenReturn(unique);

    @SuppressWarnings("unchecked")
    RowSet<Row> rows = mock(RowSet.class);
    doAnswer(invocation -> {
      Consumer<Row> action = invocation.getArgument(0);
      action.accept(row);
      return null;
    }).when(rows).forEach(any());
    return ReqsByPubYear.titlesToJsonObject(rows, "agreement",
        new Periods("2024-02", "2024-02", "1M"), 12);
  }

  private static void assertCounts(JsonObject report, long total, long unique) {
    assertEquals(new JsonArray().add("2020"), report.getJsonArray("accessCountPeriods"));
    assertEquals(total, report.getLong("totalItemRequestsTotal").longValue());
    assertEquals(unique, report.getLong("uniqueItemRequestsTotal").longValue());
    assertEquals(new JsonArray().add(total), report.getJsonArray("totalItemRequestsByPeriod"));
    assertEquals(new JsonArray().add(unique), report.getJsonArray("uniqueItemRequestsByPeriod"));
    assertEquals(new JsonObject().put("2024-02", total),
        report.getJsonArray("totalRequestsPeriodsOfUseByPeriod").getJsonObject(0));
    assertEquals(new JsonObject().put("2024-02", unique),
        report.getJsonArray("uniqueRequestsPeriodsOfUseByPeriod").getJsonObject(0));
    JsonArray items = report.getJsonArray("items");
    assertEquals(2, items.size());
    assertItem(items.getJsonObject(0), "Total_Item_Requests", total);
    assertItem(items.getJsonObject(1), "Unique_Item_Requests", unique);
  }

  private static void assertItem(JsonObject item, String metric, long count) {
    assertEquals(metric, item.getString("metricType"));
    assertEquals(count, item.getLong("accessCountTotal").longValue());
    assertEquals(new JsonArray().add(count), item.getJsonArray("accessCountsByPeriod"));
  }
}
