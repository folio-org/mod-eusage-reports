package org.folio.eusage.reports.api;

import io.vertx.core.json.JsonObject;
import java.time.LocalDate;
import java.util.List;
import org.junit.Assert;
import org.junit.Test;

public class CounterReport51ParserTest {

  @Test
  public void parseSparseMetricsByMonthAndAttributes() {
    JsonObject item = new JsonObject("""
        {
          "Title":"Journal", "Data_Type":"Journal",
          "Item_ID":{"Print_ISSN":"1111-2222","Online_ISSN":"3333-4444",
                     "ISBN":"123","DOI":"10.1234/example"},
          "Attribute_Performance":[
            {"YOP":2020,"Access_Type":"Open","Access_Method":"Regular",
             "Performance":{"Total_Item_Requests":{"2024-03":2,"2024-02":9},
                            "Unique_Item_Requests":{"2024-02":6},
                            "Unique_Title_Requests":{"2024-01":42}}},
            {"YOP":"9999","Access_Type":"Controlled","Access_Method":"TDM",
             "Performance":{"Unique_Item_Requests":{"2024-02":4}}}
          ]
        }
        """);
    List<CounterUsage> usages = CounterReport51Parser.parseUsage("5.1", item);
    Assert.assertEquals(3, usages.size());
    Assert.assertEquals(new CounterUsage("5.1", "Journal", "1111-2222", "3333-4444",
        "123", "10.1234/example", LocalDate.of(2020, 1, 1), "[2024-02-01,2024-02-29]",
        "Open", "Regular", "Journal", 9, 6), usages.getFirst());
    Assert.assertEquals("[2024-03-01,2024-03-31]", usages.get(1).usageDateRange());
    Assert.assertEquals(2, usages.get(1).totalItemRequests());
    Assert.assertEquals(0, usages.get(1).uniqueItemRequests());
    Assert.assertEquals(new CounterUsage("5.1", "Journal", "1111-2222", "3333-4444",
        "123", "10.1234/example", null, "[2024-02-01,2024-02-29]",
        "Controlled", "TDM", "Journal", 0, 4), usages.getLast());
  }

  @Test
  public void optionalMetadataAndMissingTitle() {
    JsonObject item = new JsonObject("""
        {"Attribute_Performance":[{"YOP":"0001","Data_Type":"Book",
          "Performance":{"Total_Item_Requests":{"2025-01":3}}}]}
        """);
    Assert.assertNull(CounterReport51Parser.parseUsage("5.1", item));
    item.put("Title", "Book");
    Assert.assertEquals(List.of(new CounterUsage("5.1", "Book", null, null, null, null,
        null, "[2025-01-01,2025-01-31]", null, null, "Book", 3, 0)),
        CounterReport51Parser.parseUsage("5.1", item));
  }
}
