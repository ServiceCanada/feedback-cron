package ca.gc.tbs;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

import ca.gc.tbs.service.AirtableSyncService;
import ca.gc.tbs.service.ProblemCleaningService;
import ca.gc.tbs.service.SpreadsheetService;
import ca.gc.tbs.service.TopTaskCleaningService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InOrder;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

class MainTest {

  @ParameterizedTest
  @ValueSource(
      strings = {
        "mongodb://localhost:27017",
        "mongodb://127.0.0.1:27017/pagesuccess",
        "mongodb://mongodb:27017",
        "mongodb://LOCALHOST"
      })
  void localModeAcceptsLocalMongo(String uri) {
    assertDoesNotThrow(() -> Main.requireLocalMongo(uri));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "mongodb://pagesuccess.mongo.cosmos.azure.com:10255/?ssl=true",
        "mongodb+srv://cluster0.example.net",
        "mongodb://host1:27017,host2:27017",
        "mongodb://localhost.example.com",
        "not a uri"
      })
  void localModeRefusesAnyOtherMongo(String uri) {
    assertThrows(IllegalStateException.class, () -> Main.requireLocalMongo(uri));
  }

  @Test
  void nameCleaningFailureStillSyncsThenFailsTheJob() throws Exception {
    TopTaskCleaningService topTasks = mock(TopTaskCleaningService.class);
    ProblemCleaningService problems = mock(ProblemCleaningService.class);
    SpreadsheetService spreadsheets = mock(SpreadsheetService.class);
    AirtableSyncService airtable = mock(AirtableSyncService.class);
    doThrow(new IllegalStateException("1 of 1 top task surveys could not be cleaned"))
        .when(topTasks)
        .cleanTopTaskSurveys();
    doThrow(new IllegalStateException("1 of 2 problems could not be cleaned"))
        .when(problems)
        .cleanProblems();
    Main main = new Main(topTasks, problems, spreadsheets, airtable);
    ReflectionTestUtils.setField(main, "integrationsEnabled", true);

    IllegalStateException error = assertThrows(IllegalStateException.class, () -> main.run());

    assertEquals("1 of 2 problems could not be cleaned", error.getMessage());
    assertEquals(1, error.getSuppressed().length);
    assertEquals(
        "1 of 1 top task surveys could not be cleaned", error.getSuppressed()[0].getMessage());
    InOrder order = inOrder(airtable, topTasks, problems, spreadsheets);
    order.verify(airtable).initialize();
    order.verify(topTasks).cleanTopTaskSurveys();
    order.verify(problems).cleanProblems();
    order.verify(spreadsheets).importTiers();
    order.verify(airtable).syncProblemsToAirtable();
    order.verify(airtable).completeProcessing(true);
  }

  @Test
  void nameCleaningFailureInLocalModeStillFinishesThenFails() throws Exception {
    ProblemCleaningService problems = mock(ProblemCleaningService.class);
    AirtableSyncService airtable = mock(AirtableSyncService.class);
    doThrow(new IllegalStateException("1 of 1 problems could not be cleaned"))
        .when(problems)
        .cleanProblems();
    Main main =
        new Main(
            mock(TopTaskCleaningService.class), problems, mock(SpreadsheetService.class), airtable);
    ReflectionTestUtils.setField(main, "integrationsEnabled", false);

    IllegalStateException error = assertThrows(IllegalStateException.class, () -> main.run());

    assertEquals("1 of 1 problems could not be cleaned", error.getMessage());
    verify(airtable, never()).initialize();
    verify(airtable, never()).syncProblemsToAirtable();
    verify(airtable).completeProcessing(false);
  }

  @Test
  void prodIsNotLimitedToLocalMongo() {
    MockEnvironment env =
        new MockEnvironment()
            .withProperty(
                "spring.data.mongodb.uri", "mongodb://pagesuccess.mongo.cosmos.azure.com:10255");

    assertDoesNotThrow(() -> Main.checkLocalMode(env));
  }

  @Test
  void localModeChecksTheConfiguredMongo() {
    MockEnvironment env =
        new MockEnvironment()
            .withProperty("app.integrations.enabled", "false")
            .withProperty(
                "spring.data.mongodb.uri", "mongodb://pagesuccess.mongo.cosmos.azure.com:10255");

    assertThrows(IllegalStateException.class, () -> Main.checkLocalMode(env));
  }
}
