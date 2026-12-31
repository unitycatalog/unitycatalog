package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.JsonNode;
import com.unboundid.scim2.common.types.Email;
import com.unboundid.scim2.common.types.UserResource;
import com.unboundid.scim2.common.utils.JsonUtils;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.testdatabase.TempDatabase;
import io.unitycatalog.server.testdatabase.TestDatabase;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.IntStream;
import java.util.stream.StreamSupport;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class Scim2UserServiceTest {

  // More than one database batch of users (100), so listing and filtering cross batches too.
  private static final int USERS = 110;

  @TempDatabase private static TestDatabase testDatabase;
  private static Scim2UserService service;
  private static UserResource homeUser;

  @BeforeAll
  static void setUp() {
    UserRepository userRepository = new UserRepository(null, testDatabase.sessionFactory());
    Repositories repositories = mock();
    when(repositories.getUserRepository()).thenReturn(userRepository);
    service = new Scim2UserService(mock(UnityCatalogAuthorizer.class), repositories, mock());
    // The first user is created the way a SCIM client creates one, with a home email.
    homeUser =
        service.createScimUser(
            new UserResource()
                .setUserName(email(0))
                .setEmails(
                    List.of(new Email().setValue(email(0)).setType("home").setPrimary(true))));
    IntStream.range(1, USERS)
        .forEach(
            i ->
                userRepository.createUser(
                    CreateUser.builder().name("user " + i).email(email(i)).build()));
  }

  private static String email(int i) {
    return "user-" + i + "@example.com";
  }

  /** The emails of the users a list returns, read from its JSON as a client reads it. */
  private static List<String> listEmails(Optional<String> filter) {
    return listEmails(filter, Optional.empty());
  }

  private static List<String> listEmails(Optional<String> filter, Optional<Integer> startIndex) {
    JsonNode resources =
        JsonUtils.valueToNode(service.getScimUsers(filter, startIndex, Optional.empty()))
            .get("Resources");
    return StreamSupport.stream(resources.spliterator(), false)
        .map(user -> user.get("userName").asText())
        .toList();
  }

  @Test
  void filterFindsEveryUserWhenThereIsMoreThanOnePage() {
    // A list without a filter returns one page, so some users are past it.
    assertThat(listEmails(Optional.empty())).hasSizeLessThan(USERS);

    for (int i = 0; i < USERS; i++) {
      String filter = "emails.value eq \"" + email(i) + "\"";
      assertThat(listEmails(Optional.of(filter))).containsExactly(email(i));
    }
  }

  @Test
  void filterMatchesEmailsIgnoringCaseAndFindsNothingForUnknownEmails() {
    assertThat(listEmails(Optional.of("emails.value eq \"USER-7@EXAMPLE.COM\"")))
        .containsExactly(email(7));
    assertThat(listEmails(Optional.of("emails.value eq \"User-105@Example.com\"")))
        .containsExactly(email(105));
    assertThat(listEmails(Optional.of("emails.value eq \"nobody@example.com\""))).isEmpty();
  }

  @Test
  void listingPageByPageReturnsEveryUserOnce() {
    List<String> firstPage = listEmails(Optional.empty(), Optional.of(1));
    List<String> secondPage = listEmails(Optional.empty(), Optional.of(firstPage.size() + 1));
    assertThat(firstPage).isNotEmpty();
    assertThat(secondPage).isNotEmpty().doesNotContainAnyElementsOf(firstPage);

    List<String> all = new ArrayList<>();
    for (List<String> page = firstPage; !page.isEmpty(); ) {
      all.addAll(page);
      page = listEmails(Optional.empty(), Optional.of(all.size() + 1));
    }
    assertThat(all)
        .containsExactlyInAnyOrderElementsOf(
            IntStream.range(0, USERS).mapToObj(Scim2UserServiceTest::email).toList());
  }

  @Test
  void theSelectedEmailKeepsItsTypeOnCreateAndPut() {
    assertThat(homeUser.getEmails().get(0).getType()).isEqualTo("home");
    assertThat(service.getUser(homeUser.getId()).getEmails().get(0).getType()).isEqualTo("home");
    String home = "emails[type eq \"home\"].value eq \"" + email(0) + "\"";
    String work = "emails[type eq \"work\"].value eq \"" + email(0) + "\"";
    assertThat(listEmails(Optional.of(home))).containsExactly(email(0));
    assertThat(listEmails(Optional.of(work))).isEmpty();

    UserResource put = service.getUser(homeUser.getId());
    put.getEmails().get(0).setType("other");
    service.updateUser(homeUser.getId(), put);
    assertThat(service.getUser(homeUser.getId()).getEmails().get(0).getType()).isEqualTo("other");

    // A PUT that selects another address, or none, keeps the stored type.
    put = service.getUser(homeUser.getId());
    put.setEmails(
        List.of(new Email().setValue("else@example.com").setType("home").setPrimary(true)));
    service.updateUser(homeUser.getId(), put);
    assertThat(service.getUser(homeUser.getId()).getEmails().get(0).getType()).isEqualTo("other");
    put = service.getUser(homeUser.getId());
    put.setEmails(List.of());
    service.updateUser(homeUser.getId(), put);
    assertThat(service.getUser(homeUser.getId()).getEmails().get(0).getType()).isEqualTo("other");

    // The stored address in another case is still the stored address.
    put = service.getUser(homeUser.getId());
    put.setEmails(
        List.of(new Email().setValue(email(0).toUpperCase()).setType("home").setPrimary(true)));
    service.updateUser(homeUser.getId(), put);
    assertThat(service.getUser(homeUser.getId()).getEmails().get(0).getType()).isEqualTo("home");
  }
}
