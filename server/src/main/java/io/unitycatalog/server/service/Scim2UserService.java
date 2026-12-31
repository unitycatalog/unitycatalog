package io.unitycatalog.server.service;

import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.utils.Scim2Utils.asUserResource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.fasterxml.jackson.databind.node.ValueNode;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.HttpResult;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Patch;
import com.linecorp.armeria.server.annotation.Post;
import com.linecorp.armeria.server.annotation.Produces;
import com.linecorp.armeria.server.annotation.Put;
import com.linecorp.armeria.server.annotation.StatusCode;
import com.unboundid.scim2.common.Path;
import com.unboundid.scim2.common.exceptions.BadRequestException;
import com.unboundid.scim2.common.exceptions.ResourceConflictException;
import com.unboundid.scim2.common.exceptions.ScimException;
import com.unboundid.scim2.common.exceptions.ServerErrorException;
import com.unboundid.scim2.common.filters.Filter;
import com.unboundid.scim2.common.filters.FilterType;
import com.unboundid.scim2.common.messages.ListResponse;
import com.unboundid.scim2.common.messages.PatchOpType;
import com.unboundid.scim2.common.messages.PatchOperation;
import com.unboundid.scim2.common.messages.PatchRequest;
import com.unboundid.scim2.common.types.Email;
import com.unboundid.scim2.common.types.Meta;
import com.unboundid.scim2.common.types.Name;
import com.unboundid.scim2.common.types.UserResource;
import com.unboundid.scim2.common.utils.FilterEvaluator;
import com.unboundid.scim2.common.utils.Parser;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.exception.Scim2RuntimeException;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.UserRepository;
import io.unitycatalog.server.persist.UserRepository.UserPage;
import io.unitycatalog.server.persist.model.CreateUser;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.persist.model.UpdateUser;
import io.unitycatalog.server.utils.Names;
import io.unitycatalog.server.utils.Scim2Utils;
import io.unitycatalog.server.utils.ServerProperties;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

/**
 * SCIM2-compliant user management.
 *
 * <p>This will be a SCIM 2.0 compliant user management service. The UC User data model will be a
 * minimal set of required fields that are necessary to support user management/exchange.
 *
 * <ul>
 *   <li>id - internal unique identifier for user
 *   <li>name - maps to SCIM displayName, else name.formatted, else name.givenName and
 *       name.familyName, else the email
 *   <li>email - maps to SCIM primary email, else the work email, else the first one
 *   <li>emailType - maps to the SCIM type of that email, returned as work when none is stored
 *   <li>externalId - maps to SCIM external id
 *   <li>userName - maps to SCIM primary email
 * </ul>
 */
public class Scim2UserService implements ScimService {
  private static final String ACTIVE = "active";
  private static final String DISPLAY_NAME = "displayName";
  private static final String EXTERNAL_ID = "externalId";
  private static final String GIVEN_NAME = "name.givenName";
  private static final String FAMILY_NAME = "name.familyName";
  private static final int DEFAULT_COUNT = 50;
  private static final int MAX_COUNT = 100;
  // A single literal (quoted string, number, true, false or null), then the end or and/or.
  private static final Pattern SUB_ATTRIBUTE_FILTER =
      Pattern.compile(
          "^\\s*(\\w+)\\[([^\\]]*)\\]\\.(\\w+)\\s+(eq|ne|co|sw|ew|gt|ge|lt|le)\\s+"
              + "(\"(?:[^\"\\\\]|\\\\.)*\"|-?\\d+(?:\\.\\d+)?|true|false|null)"
              + "((?:\\s+(?:and|or)\\s.*)?)\\s*$",
          Pattern.CASE_INSENSITIVE);
  // TODO(#2727): also replace emails[type eq "work"].value, once a user's email can change. Until
  // then, and for userName, a PATCH of it is a 501.
  // The attributes a PATCH replaces, by lower-case name (SCIM attribute names ignore case).
  private static final Map<String, String> SUPPORTED_ATTRIBUTES =
      Stream.of(ACTIVE, DISPLAY_NAME, EXTERNAL_ID, GIVEN_NAME, FAMILY_NAME)
          .collect(Collectors.toMap(a -> a.toLowerCase(Locale.ROOT), a -> a));
  private static final String CORE_USER_SCHEMA = "urn:ietf:params:scim:schemas:core:2.0:User";
  // The uc_users.name, uc_users.external_id and uc_users.email_type columns are varchar(255).
  private static final int MAX_LENGTH = 255;
  private final UserRepository userRepository;
  private final UnityCatalogAuthorizer authorizer;
  private final MetastoreRepository metastoreRepository;
  private final ServerProperties serverProperties;

  public Scim2UserService(
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    this.authorizer = authorizer;
    this.serverProperties = serverProperties;
    this.metastoreRepository = repositories.getMetastoreRepository();
    this.userRepository = repositories.getUserRepository();
  }

  @Get("")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression("#authorize(#principal, #metastore, OWNER)")
  @AuthorizeResourceKey(METASTORE)
  public ListResponse<UserResource> getScimUsers(
      @Param("filter") Optional<String> filter,
      @Param("startIndex") Optional<Integer> startIndex,
      @Param("count") Optional<Integer> count) {
    final Filter userFilter =
        filter.filter(f -> !f.isEmpty()).<Filter>map(this::parseFilter).orElse(null);
    FilterEvaluator filterEvaluator = new FilterEvaluator();

    // totalResults is the number of matches, so the page is cut after matching (RFC 7644 3.4.2).
    int firstIndex = Math.max(startIndex.orElse(1), 1);
    UserPage matches =
        userRepository.listUsers(
            m -> match(filterEvaluator, userFilter, asUserResource(m)),
            firstIndex - 1,
            Math.min(Math.max(count.orElse(DEFAULT_COUNT), 0), MAX_COUNT));
    List<UserResource> userResourcesList =
        matches.users().stream().map(Scim2Utils::asUserResource).toList();

    Meta meta = new Meta();
    meta.setCreated(Calendar.getInstance());
    meta.setLastModified(Calendar.getInstance());
    meta.setResourceType("User");

    ListResponse<UserResource> userResources =
        new ListResponse<>(
            matches.totalMatches(), userResourcesList, firstIndex, userResourcesList.size());
    userResources.setMeta(meta);

    return userResources;
  }

  @Post("")
  @Produces("application/scim+json")
  @StatusCode(201)
  @AuthorizeExpression("#authorize(#principal, #metastore, OWNER)")
  @AuthorizeResourceKey(METASTORE)
  public UserResource createScimUser(UserResource userResource) {
    Email primaryEmail = chooseEmail(userResource.getEmails());

    // displayName and name are optional in SCIM (RFC 7643 section 4.1.1), so a user without one is
    // known by its email.
    String name = userName(userResource).orElseGet(() -> checkNameLength(primaryEmail.getValue()));

    String pictureUrl = "";
    if (userResource.getPhotos() != null && !userResource.getPhotos().isEmpty()) {
      pictureUrl = userResource.getPhotos().get(0).getValue().toString();
    }
    try {
      User user =
          userRepository.createUser(
              CreateUser.builder()
                  .name(name)
                  .email(primaryEmail.getValue())
                  .emailType(emailType(primaryEmail))
                  .active(userResource.getActive())
                  .externalId(userResource.getExternalId())
                  .pictureUrl(pictureUrl)
                  .build());
      return asUserResource(user);
    } catch (BaseException e) {
      if (e.getErrorCode() == ErrorCode.ALREADY_EXISTS) {
        throw new Scim2RuntimeException(new ResourceConflictException(e.getMessage()));
      } else if (e.getErrorCode().getHttpStatus().isServerError()) {
        // A server failure, such as a database error, is not the caller's fault.
        throw new Scim2RuntimeException(new ServerErrorException(e.getMessage(), null, e));
      } else {
        throw new Scim2RuntimeException(new BadRequestException(e.getMessage()));
      }
    }
  }

  @Get("/{id}")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression("#authorize(#principal, #metastore, OWNER)")
  @AuthorizeResourceKey(METASTORE)
  public UserResource getUser(@Param("id") String id) {
    return asUserResource(userRepository.getUser(id));
  }

  @Put("/{id}")
  @Produces("application/scim+json")
  @StatusCode(200)
  @AuthorizeExpression("#authorize(#principal, #metastore, OWNER)")
  @AuthorizeResourceKey(METASTORE)
  public UserResource updateUser(@Param("id") String id, UserResource userResource) {
    User existing = userRepository.getUser(id);
    if (!id.equals(userResource.getId())) {
      throw new Scim2RuntimeException(new ResourceConflictException("User id mismatch."));
    }
    if (Boolean.FALSE.equals(userResource.getActive())) {
      checkNotMetastoreOwner(existing);
    }

    UpdateUser updateUser =
        UpdateUser.builder()
            .name(userName(userResource).orElse(null))
            .active(userResource.getActive())
            .externalId(userResource.getExternalId())
            .emailType(storedEmailType(userResource, existing))
            .build();

    return asUserResource(userRepository.updateUser(id, updateUser));
  }

  @Delete("/{id}")
  @AuthorizeExpression("#authorizeAny(#principal, #metastore, OWNER)")
  @AuthorizeResourceKey(METASTORE)
  public HttpResponse deleteUser(@Param("id") String id) {
    User user = userRepository.getUser(id);
    checkNotMetastoreOwner(user);
    authorizer.clearAuthorizationsForPrincipal(
        UUID.fromString(Objects.requireNonNull(user.getId())));
    userRepository.deleteUser(user.getId());
    return HttpResponse.of(HttpStatus.OK);
  }

  @Patch("/{id}")
  @Produces("application/scim+json")
  @AuthorizeExpression("#authorize(#principal, #metastore, OWNER)")
  @AuthorizeResourceKey(METASTORE)
  public HttpResult<UserResource> patchUser(@Param("id") String id, PatchRequest patchRequest) {
    // Only a replace of a supported attribute is accepted. Any other operation, path or attribute
    // is refused as a whole, so no part of the request is applied.
    List<PatchOperation> operations = patchRequest.getOperations();
    List<Map<String, JsonNode>> changes =
        operations.stream().map(Scim2UserService::changes).toList();
    if (changes.isEmpty() || changes.contains(null)) {
      // TODO(#2205): throw the SCIM NotImplementedException so the 501 carries a SCIM Error body.
      return HttpResult.of(HttpStatus.NOT_IMPLEMENTED);
    }
    // Every value is validated before anything is applied; the last operation wins.
    List<Map<String, Object>> parsed = changes.stream().map(this::parse).toList();
    Map<String, Object> latest = new HashMap<>();
    parsed.forEach(latest::putAll);
    Boolean active = (Boolean) latest.get(ACTIVE);
    String externalId = (String) latest.get(EXTERNAL_ID);
    if (externalId != null) {
      checkLength("An external id", externalId);
    }
    UserResource nameParts = new UserResource().setDisplayName((String) latest.get(DISPLAY_NAME));
    nameParts.setName(
        new Name()
            .setGivenName((String) latest.get(GIVEN_NAME))
            .setFamilyName((String) latest.get(FAMILY_NAME)));
    // A name change needs displayName, or both name parts: one part alone cannot rebuild the stored
    // name, and a blank name cannot replace it.
    boolean isNameChange =
        Stream.of(DISPLAY_NAME, GIVEN_NAME, FAMILY_NAME).anyMatch(latest::containsKey);
    boolean isPartialName =
        !isNotBlank(nameParts.getDisplayName())
            && (nameParts.getName().getGivenName() == null)
                != (nameParts.getName().getFamilyName() == null);
    String name = isPartialName ? null : userName(nameParts).orElse(null);
    if (isNameChange && name == null) {
      throw new Scim2RuntimeException(
          BadRequestException.invalidValue(
              "A name change needs displayName, or both name.givenName and name.familyName."));
    }
    if (Boolean.FALSE.equals(active)) {
      checkNotMetastoreOwner(userRepository.getUser(id));
    }
    return HttpResult.of(
        asUserResource(
            userRepository.updateUser(
                id,
                UpdateUser.builder().name(name).active(active).externalId(externalId).build())));
  }

  /** The primary email, else the work email, else the first one. */
  private static Email chooseEmail(List<Email> emails) {
    List<Email> candidates =
        emails == null ? List.of() : emails.stream().filter(e -> isNotBlank(e.getValue())).toList();
    return candidates.stream()
        .filter(email -> Boolean.TRUE.equals(email.getPrimary()))
        .findFirst()
        .or(() -> candidates.stream().filter(e -> "work".equalsIgnoreCase(e.getType())).findFirst())
        .or(() -> candidates.stream().findFirst())
        .orElseThrow(
            () ->
                new Scim2RuntimeException(
                    BadRequestException.invalidValue(
                        "A user needs at least one entry in emails.")));
  }

  /** The type of an email, or null when it has none; longer than the column holds is a 400. */
  private static String emailType(Email email) {
    return isNotBlank(email.getType()) ? checkLength("An email type", email.getType()) : null;
  }

  /**
   * The type a PUT gives the stored email: the type of the email it selects, when that email is the
   * stored address. A PUT cannot change the address, so when it selects another email or none, this
   * is null and the stored type is kept.
   */
  private static String storedEmailType(UserResource userResource, User existing) {
    List<Email> emails = userResource.getEmails();
    if (emails == null || emails.stream().noneMatch(e -> isNotBlank(e.getValue()))) {
      return null;
    }
    Email selected = chooseEmail(emails);
    return Names.lower(selected.getValue()).equals(existing.getEmail())
        ? emailType(selected)
        : null;
  }

  /** The single name UC stores for a SCIM user; empty if the request carries none. */
  private static Optional<String> userName(UserResource user) {
    Name name = user.getName();
    String formatted = name == null ? null : name.getFormatted();
    String givenAndFamily =
        name == null
            ? null
            : Stream.of(name.getGivenName(), name.getFamilyName())
                .filter(Scim2UserService::isNotBlank)
                .collect(Collectors.joining(" "));
    return Stream.of(user.getDisplayName(), formatted, givenAndFamily)
        .filter(Scim2UserService::isNotBlank)
        .findFirst()
        .map(Scim2UserService::checkNameLength);
  }

  private static String checkNameLength(String name) {
    return checkLength("A user name", name);
  }

  /** A longer value is refused as a bad request, not a 500 from the database column. */
  private static String checkLength(String subject, String value) {
    if (value.length() > MAX_LENGTH) {
      throw new Scim2RuntimeException(
          BadRequestException.invalidValue(
              subject + " can have at most " + MAX_LENGTH + " characters."));
    }
    return value;
  }

  private static boolean isNotBlank(String value) {
    return value != null && !value.isBlank();
  }

  /**
   * The supported attributes a replace sets, by canonical name, or null if the operation is not a
   * replace or touches anything else. The attribute comes from the path, or from the keys of the
   * value when there is no path; the value may hold dotted keys or nested objects.
   */
  private static Map<String, JsonNode> changes(PatchOperation operation) {
    if (operation.getOpType() != PatchOpType.REPLACE) {
      return null;
    }
    JsonNode value = operation.getJsonNode();
    Path path = operation.getPath();
    Map<String, JsonNode> changes = new HashMap<>();
    boolean isSupported =
        path == null
            ? collect(changes, "", value)
            : isUserAttributePath(path) && collect(changes, attributeName(path), value);
    return isSupported && !changes.isEmpty() ? changes : null;
  }

  /** Adds the leaf attributes of value under prefix; false if one is not supported. */
  private static boolean collect(Map<String, JsonNode> changes, String prefix, JsonNode value) {
    if (!value.isObject()) {
      String attribute = SUPPORTED_ATTRIBUTES.get(prefix.toLowerCase(Locale.ROOT));
      if (attribute != null) {
        changes.put(attribute, unwrapSingleValue(value));
      }
      return attribute != null;
    }
    // An empty object names no attribute, so it would otherwise count as supported and be dropped.
    return !value.isEmpty()
        && value.properties().stream()
            .allMatch(
                field ->
                    collect(
                        changes,
                        prefix.isEmpty() ? field.getKey() : prefix + "." + field.getKey(),
                        field.getValue()));
  }

  /** A path without a filter, optionally under the core User schema URN. */
  private static boolean isUserAttributePath(Path path) {
    boolean isCoreSchema =
        path.getSchemaUrn() == null || CORE_USER_SCHEMA.equalsIgnoreCase(path.getSchemaUrn());
    return isCoreSchema
        && path.size() > 0
        && IntStream.range(0, path.size())
            .allMatch(i -> path.getElement(i).getValueFilter() == null);
  }

  private static String attributeName(Path path) {
    return IntStream.range(0, path.size())
        .mapToObj(i -> path.getElement(i).getAttribute())
        .collect(Collectors.joining("."));
  }

  /** The typed values of one operation: a Boolean for active, else a String. */
  private Map<String, Object> parse(Map<String, JsonNode> change) {
    Map<String, Object> values = new HashMap<>();
    change.forEach(
        (attribute, value) -> {
          if (ACTIVE.equals(attribute)) {
            values.put(attribute, parseActive(value));
          } else if (value.isTextual()) {
            values.put(attribute, value.textValue());
          } else {
            throw new Scim2RuntimeException(
                BadRequestException.invalidValue(attribute + " must be a string."));
          }
        });
    return values;
  }

  private static JsonNode unwrapSingleValue(JsonNode value) {
    return value.isArray() && value.size() == 1 ? value.get(0) : value;
  }

  private boolean parseActive(JsonNode value) {
    if (value.isBoolean()) {
      return value.booleanValue();
    }
    if (value.isTextual() && "true".equalsIgnoreCase(value.textValue())) {
      return true;
    }
    if (value.isTextual() && "false".equalsIgnoreCase(value.textValue())) {
      return false;
    }
    throw new Scim2RuntimeException(new BadRequestException("active must be true or false."));
  }

  // With authorization disabled, every authorize() call returns true, so the owner check only
  // means something when authorization is enabled.
  private void checkNotMetastoreOwner(User user) {
    if (!serverProperties.isAuthorizationEnabled()) {
      return;
    }
    UUID metastoreId = metastoreRepository.getMetastoreId();
    UUID userId = UUID.fromString(user.getId());
    if (authorizer.authorize(userId, METASTORE, metastoreId, Privileges.OWNER)) {
      throw new BaseException(
          ErrorCode.FAILED_PRECONDITION,
          "The metastore owner can't be deleted or deactivated: " + user.getEmail());
    }
  }

  private Filter parseFilter(String filter) {
    try {
      return lowercaseEmails(Parser.parseFilter(inlineSubAttribute(filter)), /* inEmails= */ false);
    } catch (BadRequestException e) {
      throw new Scim2RuntimeException(e);
    }
  }

  /**
   * Rewrites {@code attr[inner].sub op value}, the form Entra sends for {@code emails[type eq
   * "work"].value eq "x"}, to {@code attr[(inner) and sub op value]}, which the scim2-sdk parser
   * accepts. Any other filter is returned unchanged.
   */
  private static String inlineSubAttribute(String filter) {
    return SUB_ATTRIBUTE_FILTER.matcher(filter).replaceFirst("$1[($2) and $3 $4 $5]$6");
  }

  /**
   * Drops the core User schema URN from a filter path. The evaluator matches resource attributes by
   * their plain name, so {@code urn:...:User:userName} must read as {@code userName}.
   */
  private static Path unqualified(Path path) {
    if (path == null || !CORE_USER_SCHEMA.equalsIgnoreCase(path.getSchemaUrn())) {
      return path;
    }
    Path plain = Path.root();
    for (Path.Element element : path) {
      plain = plain.attribute(element.getAttribute(), element.getValueFilter());
    }
    return plain;
  }

  /**
   * Returns the lower-case attribute name of a filter path, such as {@code emails.value}, whether
   * or not the path carries a schema URN.
   */
  private static String lowerAttributeName(Path path) {
    List<String> names = new ArrayList<>();
    for (Path.Element element : path) {
      names.add(Names.lower(element.getAttribute()));
    }
    return String.join(".", names);
  }

  /**
   * Lower-cases what a filter compares an email with ({@code userName}, {@code emails.value}, or
   * {@code value} inside {@code emails[...]}), since emails are stored lower-case.
   */
  private static Filter lowercaseEmails(Filter filter, boolean inEmails) {
    if (filter.isCombiningFilter()) {
      List<Filter> parts =
          filter.getCombinedFilters().stream().map(f -> lowercaseEmails(f, inEmails)).toList();
      return filter.getFilterType() == FilterType.AND ? Filter.and(parts) : Filter.or(parts);
    }
    if (filter.isNotFilter()) {
      return Filter.not(lowercaseEmails(filter.getInvertedFilter(), inEmails));
    }
    Path path = unqualified(filter.getAttributePath());
    if (filter.isComplexValueFilter()) {
      boolean isEmails = "emails".equals(lowerAttributeName(path));
      return Filter.hasComplexValue(path, lowercaseEmails(filter.getValueFilter(), isEmails));
    }
    String attribute = lowerAttributeName(path);
    boolean isEmail =
        "username".equals(attribute)
            || "emails.value".equals(attribute)
            || (inEmails && "value".equals(attribute));
    if (!isEmail
        || !filter.isComparisonFilter()
        || filter.getComparisonValue() == null
        || !filter.getComparisonValue().isTextual()) {
      return filter;
    }
    ValueNode value = TextNode.valueOf(Names.lower(filter.getComparisonValue().textValue()));
    return switch (filter.getFilterType()) {
      case EQUAL -> Filter.eq(path, value);
      case NOT_EQUAL -> Filter.ne(path, value);
      case CONTAINS -> Filter.co(path, value);
      case STARTS_WITH -> Filter.sw(path, value);
      case ENDS_WITH -> Filter.ew(path, value);
      case GREATER_THAN -> Filter.gt(path, value);
      case GREATER_OR_EQUAL -> Filter.ge(path, value);
      case LESS_THAN -> Filter.lt(path, value);
      case LESS_OR_EQUAL -> Filter.le(path, value);
      default -> filter;
    };
  }

  private boolean match(FilterEvaluator filterEvaluator, Filter userFilter, UserResource user) {
    try {
      return (userFilter == null
          || userFilter.visit(filterEvaluator, user.asGenericScimResource().getObjectNode()));
    } catch (ScimException e) {
      throw new Scim2RuntimeException(e);
    }
  }
}
