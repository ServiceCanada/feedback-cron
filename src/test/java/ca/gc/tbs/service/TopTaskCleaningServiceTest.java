package ca.gc.tbs.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import ca.gc.tbs.domain.TopTaskSurvey;
import ca.gc.tbs.repository.TopTaskRepository;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TopTaskCleaningServiceTest {

  private ContentService contentService;
  private TopTaskRepository topTaskRepository;
  private TopTaskCleaningService service;

  @BeforeEach
  void setUp() {
    contentService = mock(ContentService.class);
    topTaskRepository = mock(TopTaskRepository.class);
    service = new TopTaskCleaningService(contentService, topTaskRepository);
  }

  @Test
  void failedCleaningFailsTheJobAndLeavesTheRecordUncleaned() {
    TopTaskSurvey task = task("1");
    when(topTaskRepository.findByProcessed("false")).thenReturn(new ArrayList<>(List.of(task)));
    when(contentService.cleanContent(anyString(), any()))
        .thenThrow(new IllegalStateException("boom"));

    IllegalStateException error =
        assertThrows(IllegalStateException.class, service::cleanTopTaskSurveys);

    assertEquals("1 of 1 top task surveys could not be cleaned", error.getMessage());
    assertNull(task.getPersonalInfoProcessed());
    assertEquals("false", task.getProcessed());
    verify(topTaskRepository, never()).save(task);
  }

  @Test
  void cleansWithTheSurveysLanguage() {
    TopTaskSurvey french = task("1");
    french.setLanguage("fr");
    when(topTaskRepository.findByProcessed("false")).thenReturn(new ArrayList<>(List.of(french)));
    when(contentService.cleanContent("Jane Doe", "fr")).thenReturn("[NOM]");

    service.cleanTopTaskSurveys();

    assertEquals("[NOM]", french.getTaskOther());
  }

  @Test
  void oneFailedRecordDoesNotStopTheRest() {
    TopTaskSurvey cleaned = task("1");
    TopTaskSurvey failed = task("2");
    failed.setTaskOther("A different comment");
    when(topTaskRepository.findByProcessed("false"))
        .thenReturn(new ArrayList<>(List.of(cleaned, failed)));
    when(contentService.cleanContent(eq("Jane Doe"), any())).thenReturn("[NAME]");
    when(contentService.cleanContent(eq("A different comment"), any()))
        .thenThrow(new IllegalStateException("boom"));

    IllegalStateException error =
        assertThrows(IllegalStateException.class, service::cleanTopTaskSurveys);

    assertEquals("1 of 2 top task surveys could not be cleaned", error.getMessage());
    assertEquals("true", cleaned.getPersonalInfoProcessed());
    assertEquals("true", cleaned.getProcessed());
    assertEquals("[NAME]", cleaned.getTaskOther());
    assertNull(failed.getPersonalInfoProcessed());
    assertEquals("false", failed.getProcessed());
    assertEquals("A different comment", failed.getTaskOther());
    verify(topTaskRepository).save(cleaned);
    verify(topTaskRepository, never()).save(failed);
  }

  private static TopTaskSurvey task(String id) {
    TopTaskSurvey task = new TopTaskSurvey();
    task.setId(id);
    task.setProcessed("false");
    task.setTaskOther("Jane Doe");
    return task;
  }
}
