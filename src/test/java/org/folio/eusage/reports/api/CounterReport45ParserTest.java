package org.folio.eusage.reports.api;

import io.vertx.core.json.JsonObject;
import java.time.LocalDate;
import java.util.List;
import java.util.Objects;
import org.junit.Assert;
import org.junit.Test;

public class CounterReport45ParserTest {

  @Test
  public void parseRelease5WithoutItemId() {
    JsonObject item = new JsonObject("""
        {
          "Title": "Aequationes Mathematicae", "YOP": "2018",
          "Access_Type": "Controlled", "Access_Method": "Regular", "Data_Type": "Journal",
          "Performance": [{
            "Period": {"Begin_Date":"2024-01-01","End_Date":"2024-01-31"},
            "Instance": [{"Metric_Type":"Total_Item_Investigations","Count":1},
                         {"Metric_Type":"Unique_Item_Investigations","Count":1},
                         {"Metric_Type":"Total_Item_Requests","Count":1},
                         {"Metric_Type":"Unique_Item_Requests","Count":1}]
          }]
        }
        """);
    Assert.assertEquals(List.of(new CounterUsage("5", "Aequationes Mathematicae",
        null, null, null, null, LocalDate.of(2018, 1, 1), "[2024-01-01,2024-01-31]",
        "Controlled", "Regular", "Journal", 1, 1)), CounterReport45Parser.parseUsage("5", item));
  }

  @Test
  public void parseRelease5() {
    JsonObject item = new JsonObject("""
        {
          "Title": "Journal", "YOP": "2021", "Access_Type": "OA_Gold",
          "Access_Method": "Regular", "Data_Type": "Journal",
          "Item_ID": [{"Type":"Print_ISSN","Value":"1234-5678"},
                      {"Type":"Online_ISSN","Value":"2345-6789"}],
          "Performance": [{
            "Period": {"Begin_Date":"2023-02-05","End_Date":"2023-02-18"},
            "Instance": [{"Metric_Type":"Total_Item_Requests","Count":12},
                         {"Metric_Type":"Unique_Item_Requests","Count":7}]
          }]
        }
        """);
    Assert.assertEquals(List.of(new CounterUsage("5", "Journal", "1234-5678", "2345-6789",
        null, null, LocalDate.of(2021, 1, 1), "[2023-02-05,2023-02-18]", "OA_Gold",
        "Regular", "Journal", 12, 7)), CounterReport45Parser.parseUsage("5", item));
  }

  @Test
  public void parseRelease4() {
    JsonObject item = new JsonObject("""
        {
          "itemName": "Book",
          "itemIdentifier": [{"type":"ISBN","value":"9780123456789"}],
          "itemPerformance": [{
            "period": {"begin":"2018-01-01","end":"2018-01-31"},
            "instance": [
              {"metricType":"FT_TOTAL","count":4},
              {"metricType":"FT_HTML","count":3},
              {"metricType":"FT_PDF","count":1}
            ]
          }]
        }
        """);
    Assert.assertEquals(List.of(new CounterUsage("4", "Book", null, null, "9780123456789", null,
            null, "[2018-01-01,2018-01-31]", null, null, null, 4, 0)),
        CounterReport45Parser.parseUsage("4", item));
  }

  @Test
  public void parseRelease4WithItemDataType() {
    JsonObject item = new JsonObject("""
        {
          "itemName": "Example title",
          "itemDataType": "BOOK",
          "itemIdentifier": [],
          "itemPerformance": []
        }
        """);
    Assert.assertEquals("BOOK", Objects.requireNonNull(CounterReport45Parser.parseUsage("4", item)).getFirst().dataType());
  }

  @Test
  public void skipUntitledItem() {
    Assert.assertNull(CounterReport45Parser.parseUsage(null, new JsonObject()));
  }
}
