package ca.gc.tbs.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ca.gc.tbs.domain.Problem;
import ca.gc.tbs.repository.ProblemRepository;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class AirtableSyncServiceTest {

  private ProblemRepository problemRepository;
  private SpreadsheetService spreadsheetService;
  private AirtableSyncService service;

  @BeforeEach
  void setUp() {
    problemRepository = mock(ProblemRepository.class);
    spreadsheetService = mock(SpreadsheetService.class);
    service = new AirtableSyncService(problemRepository, spreadsheetService);
  }

  @Test
  void prodOnlyCompletesProblemsSyncedToAirtable() {
    Problem synced = cleanedProblem("true");
    Problem notSynced = cleanedProblem(null);
    unprocessed(synced, notSynced);

    service.completeProcessing(true);

    assertEquals("true", synced.getProcessed());
    assertNull(notSynced.getProcessed());
  }

  @Test
  void localModeCompletesCleanedProblemsWithoutAirtable() {
    Problem cleaned = cleanedProblem(null);
    Problem notCleaned = new Problem();
    unprocessed(cleaned, notCleaned);

    service.completeProcessing(false);

    assertEquals("true", cleaned.getProcessed());
    assertNull(notCleaned.getProcessed());
  }

  @Test
  void aRecordWhoseNameCleaningFailedIsNotSynced() {
    Problem failed = unsyncedProblem("failed", "false");
    Problem cleaned = unsyncedProblem("cleaned", "true");
    String failedUrl = failed.getUrl();
    when(problemRepository.findByAirTableSync(null)).thenReturn(new ArrayList<>(List.of(cleaned)));
    when(problemRepository.findByAirTableSync("false"))
        .thenReturn(new ArrayList<>(List.of(failed)));
    when(spreadsheetService.isTier2Url(anyString())).thenReturn(true);

    service.syncProblemsToAirtable();

    assertNull(failed.getAirTableSync());
    assertEquals("false", failed.getPersonalInfoProcessed());
    assertEquals(failedUrl, failed.getUrl());
    assertEquals("true", cleaned.getAirTableSync());
    verify(problemRepository).saveAll(List.of(cleaned));
  }

  @Test
  void aRecordThatArrivesAfterCleaningIsNotSynced() {
    Problem late = unsyncedProblem("late", null);
    Problem cleaned = unsyncedProblem("cleaned", "true");
    String lateUrl = late.getUrl();
    when(problemRepository.findByAirTableSync(null))
        .thenReturn(new ArrayList<>(List.of(late, cleaned)));
    when(problemRepository.findByAirTableSync("false")).thenReturn(new ArrayList<>());
    when(spreadsheetService.isTier2Url(anyString())).thenReturn(true);

    service.syncProblemsToAirtable();

    assertNull(late.getAirTableSync());
    assertNull(late.getPersonalInfoProcessed());
    assertEquals(lateUrl, late.getUrl());
    assertEquals("true", cleaned.getAirTableSync());
    verify(problemRepository).saveAll(List.of(cleaned));
  }

  @Test
  void initializeFailsWithoutAirtableSettings() {
    ReflectionTestUtils.setField(service, "airtableKey", "");
    ReflectionTestUtils.setField(service, "problemAirtableBase", "");
    ReflectionTestUtils.setField(service, "problemAirtableTab", "");

    assertThrows(IllegalStateException.class, service::initialize);
  }

  private Problem unsyncedProblem(String id, String personalInfoProcessed) {
    Problem problem = new Problem();
    problem.setId(id);
    problem.setPersonalInfoProcessed(personalInfoProcessed);
    problem.setUrl("https://www.canada.ca/en/" + id);
    problem.setProblemDetails("comment for " + id);
    return problem;
  }

  private Problem cleanedProblem(String airTableSync) {
    Problem problem = new Problem();
    problem.setPersonalInfoProcessed("true");
    problem.setAirTableSync(airTableSync);
    return problem;
  }

  private void unprocessed(Problem... problems) {
    when(problemRepository.findByProcessed("false")).thenReturn(new ArrayList<>(List.of(problems)));
    when(problemRepository.findByProcessed(null)).thenReturn(new ArrayList<>());
  }
}
