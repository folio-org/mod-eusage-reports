package org.folio.eusage.reports.api;

import org.folio.okapi.testing.UtilityClassTester;
import org.junit.Test;

public class UtilityClassesTest {
  @Test
  public void utilityClasses() {
    UtilityClassTester.assertUtilityClass(CostPerUse.class);
    UtilityClassTester.assertUtilityClass(CsvReports.class);
    UtilityClassTester.assertUtilityClass(ReqsByDateOfUse.class);
    UtilityClassTester.assertUtilityClass(ReqsByPubYear.class);
    UtilityClassTester.assertUtilityClass(UseOverTime.class);
    UtilityClassTester.assertUtilityClass(CounterReport45Parser.class);
    UtilityClassTester.assertUtilityClass(CounterReport51Parser.class);
  }
}
