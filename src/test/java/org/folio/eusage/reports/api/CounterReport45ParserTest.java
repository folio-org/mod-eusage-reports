package org.folio.eusage.reports.api;

import io.vertx.core.json.JsonObject;
import java.time.LocalDate;
import java.util.List;
import org.junit.Assert;
import org.junit.Test;

public class CounterReport45ParserTest {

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
            "instance": [{"Metric_Type":"Total_Item_Requests","count":4}]
          }]
        }
        """);
    Assert.assertEquals(List.of(new CounterUsage("4", "Book", null, null, "9780123456789", null,
            null, "[2018-01-01,2018-01-31]", null, null, null, 4, 0)),
        CounterReport45Parser.parseUsage("4", item));
  }

  @Test
  public void skipUntitledItem() {
    Assert.assertNull(CounterReport45Parser.parseUsage(null, new JsonObject()));
  }
}
