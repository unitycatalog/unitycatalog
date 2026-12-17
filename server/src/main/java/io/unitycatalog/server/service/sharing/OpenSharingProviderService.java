package io.unitycatalog.server.service.sharing;

import static io.unitycatalog.server.model.SecurableType.METASTORE;
import static io.unitycatalog.server.model.SecurableType.SHARE;

import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.server.annotation.Default;
import com.linecorp.armeria.server.annotation.Delete;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import com.linecorp.armeria.server.annotation.Get;
import com.linecorp.armeria.server.annotation.Param;
import com.linecorp.armeria.server.annotation.Patch;
import com.linecorp.armeria.server.annotation.Post;
import com.linecorp.armeria.server.annotation.ProducesJson;
import com.linecorp.armeria.server.annotation.StatusCode;
import io.opensharing.ObjectNames;
import io.opensharing.auth.Ownership;
import io.opensharing.auth.UserContext;
import io.opensharing.http.ApiException;
import io.opensharing.http.ListResponse;
import io.opensharing.runtime.OpenSharing;
import io.opensharing.share.CreateShareRequest;
import io.opensharing.share.ShareEntity;
import io.opensharing.share.ShareResponse;
import io.opensharing.share.ShareService;
import io.opensharing.share.UpdateShareRequest;
import io.unitycatalog.control.model.User;
import io.unitycatalog.server.auth.UnityCatalogAuthorizer;
import io.unitycatalog.server.auth.annotation.AuthorizeExpression;
import io.unitycatalog.server.auth.annotation.AuthorizeKey;
import io.unitycatalog.server.auth.annotation.AuthorizeResourceKey;
import io.unitycatalog.server.auth.annotation.ResponseAuthorizeFilter;
import io.unitycatalog.server.model.SecurableType;
import io.unitycatalog.server.persist.MetastoreRepository;
import io.unitycatalog.server.persist.OwnershipRepository;
import io.unitycatalog.server.persist.Repositories;
import io.unitycatalog.server.persist.model.Privileges;
import io.unitycatalog.server.service.AuthorizedService;
import io.unitycatalog.server.service.RegisteredService;
import io.unitycatalog.server.utils.IdentityUtils;
import io.unitycatalog.server.utils.ServerProperties;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import java.sql.Connection;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Stream;
import org.hibernate.Session;

/**
 * OpenSharing's provider API for shares, served by Unity Catalog. UC authenticates callers and
 * authorizes each method by its expression, for both sharing privileges and ownership, per item for
 * listings. Share owners are recorded in UC's authorizer, so expressions can name them. Bodies and
 * errors keep OpenSharing's wire format: the server registers this service with OpenSharing's JSON
 * mapper and {@link OpenSharingExceptionHandler}.
 */
@ProducesJson
public final class OpenSharingProviderService extends AuthorizedService
    implements RegisteredService {

  private static final String OWN_SHARE = "#authorize(#principal, #share, OWNER)";

  /** Transferring a share's ownership, to the ownerId the body sets: takes the metastore owner. */
  private static final String TRANSFER_SHARE =
      """
      #ownerId != null && #authorize(#principal, #metastore, OWNER)
      """;

  private static final String READ_SHARE =
      """
      #authorizeAny(#principal, #metastore, OWNER, USE_SHARE) ||
      #authorize(#principal, #share, OWNER)
      """;

  private final ShareService shares;
  private final MetastoreRepository metastore;
  private final OwnershipRepository ownership;
  private final HibernateTransactions transactions;

  // The lock of a share or recipient, found by the object's name. A transfer runs under it, and so
  // does every load of the object's owner into the live policy, so that no load runs while a
  // transfer of the object commits. Two names may have one lock, and then just wait for each other.
  private final Lock[] ownerLocks =
      Stream.generate(ReentrantLock::new).limit(64).toArray(Lock[]::new);
  private final OpenSharingExceptionHandler exceptionHandler = new OpenSharingExceptionHandler();

  OpenSharingProviderService(
      OpenSharing openSharing,
      HibernateTransactions transactions,
      UnityCatalogAuthorizer authorizer,
      Repositories repositories,
      ServerProperties serverProperties) {
    super(authorizer, repositories, serverProperties);
    this.shares = openSharing.shares();
    this.metastore = repositories.getMetastoreRepository();
    this.ownership = repositories.getOwnershipRepository();
    this.transactions = transactions;
  }

  /**
   * {@code POST /shares}: creates a share owned by the caller. The share and its owner record in
   * UC's authorizer are one unit of work: when recording the owner fails, the share is not created.
   */
  @Post("/shares")
  @StatusCode(201)
  @AuthorizeExpression("#authorizeAny(#principal, #metastore, OWNER, CREATE_SHARE)")
  @AuthorizeResourceKey(METASTORE)
  public ShareResponse createShare(CreateShareRequest request) {
    // Looked up before the transaction, which would otherwise hold its connection while the lookup
    // takes others from the pool.
    UserContext caller = user();
    ShareResponse created =
        transactions.inTransaction(
            false,
            session -> {
              ShareResponse share = shares.create(caller, request);
              ownership.initializeOwner(
                  session.unwrap(Session.class),
                  UUID.fromString(share.id()),
                  IdentityUtils.findPrincipalEmailAddress());
              return share;
            });
    // The owner is loaded once the create transaction has committed, as the authorizer reads
    // committed grants.
    Lock ownerLock = ownerLock(ShareEntity.class, created.name());
    ownerLock.lock();
    try {
      initializeBasicAuthorization(created.id());
    } finally {
      ownerLock.unlock();
    }
    return created;
  }

  /**
   * {@code GET /shares}: lists every share with USE SHARE, otherwise the caller's own. Each page is
   * filtered per share after it is read, as UC's own listings are, so a page can come back short or
   * empty with more to follow.
   */
  @Get("/shares")
  @AuthorizeExpression(READ_SHARE)
  @ResponseAuthorizeFilter
  @AuthorizeResourceKey(METASTORE)
  public ListResponse<ShareResponse> listShares(
      @Param("maxResults") Optional<Integer> maxResults,
      @Param("pageToken") Optional<String> pageToken) {
    return visible(SHARE, shares.listAll(maxResults.orElse(null), pageToken.orElse(null)));
  }

  /**
   * {@code GET /shares/{share}}: gets a share by name in any case, with the tables in it when
   * {@code include_shared_data} is true. Owner or USE SHARE.
   */
  @Get("/shares/{share}")
  @AuthorizeExpression(READ_SHARE)
  @AuthorizeResourceKey(METASTORE)
  public ShareResponse getShare(
      @Param("share") @AuthorizeResourceKey(SHARE) String share,
      @Param("include_shared_data") @Default("false") boolean includeSharedData) {
    return shares.get(user(), share, includeSharedData);
  }

  /**
   * {@code PATCH /shares/{share}}: applies the table removes, then the adds, then the other fields
   * set in the body, all or nothing. Owner only; the metastore owner may instead transfer the share
   * to the enabled UC user the body's {@code ownerId} names, which moves the owner record in UC's
   * authorizer in the transaction of OpenSharing's own change.
   */
  @Patch("/shares/{share}")
  @AuthorizeExpression(OWN_SHARE + " || " + TRANSFER_SHARE)
  @AuthorizeResourceKey(METASTORE)
  public ShareResponse updateShare(
      @Param("share") @AuthorizeResourceKey(SHARE) String share,
      @AuthorizeKey(key = "ownerId") UpdateShareRequest request) {
    UserContext caller = user();
    if (request.ownerId() == null) {
      return shares.update(caller, share, request);
    }
    User newOwner = newOwner(caller, "share '" + share + "'", request.ownerId());
    UpdateShareRequest transfer =
        new UpdateShareRequest(
            request.displayName(),
            request.comment(),
            request.properties(),
            request.updates(),
            newOwner.getId());
    return transferOwnership(
        newOwner,
        ShareEntity.class,
        share,
        () -> shares.update(caller, share, transfer),
        ShareResponse::id);
  }

  /**
   * {@code DELETE /shares/{share}}: deletes the share, then its records in UC's authorizer. Owner
   * only.
   */
  @Delete("/shares/{share}")
  @AuthorizeExpression(OWN_SHARE)
  public HttpResponse deleteShare(@Param("share") @AuthorizeResourceKey(SHARE) String share) {
    UUID id = id(SHARE, share);
    shares.delete(user(), share);
    // The authorizer writes on a connection of its own, so its records go once the delete has
    // committed, as after UC's own deletes: a delete that fails leaves the share with its owner.
    removeAuthorizations(id.toString());
    return HttpResponse.of(HttpStatus.NO_CONTENT);
  }

  @Override
  public ExceptionHandlerFunction exceptionHandler() {
    return exceptionHandler;
  }

  private UUID id(SecurableType type, String name) {
    return keyMapper.mapResourceKeys(Map.<SecurableType, Object>of(type, name)).get(type);
  }

  /** The items of {@code page} the caller may see, by each method's expression. */
  private <T> ListResponse<T> visible(SecurableType type, ListResponse<T> page) {
    List<T> items = new ArrayList<>(page.items());
    applyResponseFilter(type, items);
    return new ListResponse<>(items, page.nextPageToken());
  }

  /** The caller UC's auth decorator authenticated, as OpenSharing's durable owner identity. */
  private UserContext user() {
    UUID id = userRepository.findPrincipalId();
    if (id == null) {
      throw ApiException.unauthenticated("Unity Catalog did not authenticate the caller");
    }
    // OpenSharing trusts the admin flag as given, like the id: a metastore OWNER may transfer the
    // ownership of any share or recipient.
    boolean admin =
        authorizer.authorize(
            id, SecurableType.METASTORE, metastore.getMetastoreId(), Privileges.OWNER);
    return new UserContext(id.toString(), null, IdentityUtils.findPrincipalEmailAddress(), admin);
  }

  /**
   * The enabled UC user a transfer's {@code ownerId} names, for a caller who may transfer. Both
   * sides then record that user's own id, so an id written another way, such as in upper case,
   * can't leave them disagreeing on the owner.
   */
  private User newOwner(UserContext caller, String what, String ownerId) {
    // Only a caller who may transfer learns whether the id names a user.
    Ownership.checkAdminTransferOwner(caller, what, ownerId, /* otherChanges= */ false);
    UUID id;
    try {
      id = UUID.fromString(ownerId);
    } catch (IllegalArgumentException e) {
      throw ApiException.invalidParameter("ownerId must be the id of a Unity Catalog user");
    }
    User user = userRepository.getUser(id.toString());
    if (user.getState() != User.StateEnum.ENABLED) {
      throw ApiException.invalidParameter("user '" + user.getEmail() + "' is not enabled");
    }
    return user;
  }

  /**
   * Runs OpenSharing's transfer and moves the OWNER record in UC's authorizer to the new owner in
   * one transaction, then loads that record into the live policy. The transaction starts by locking
   * the object's row, so transfers of one object take turns, and each replaces whichever owner the
   * one before it left, on both sides.
   *
   * <p>The policy is not reloaded as a whole, as it is after UC's own owner changes. On H2 2.2.224
   * a query that is run again can get the result of a run that overlapped a commit, without that
   * commit. The reload of the whole policy is the same query after every owner change, so it could
   * miss this transfer when another owner change reloaded while this one committed. The load of one
   * object's owner can only be misled by a load for the same object, and {@link #ownerLock} keeps
   * those apart from the object's transfers.
   *
   * @param entity OpenSharing's entity of the object
   * @param name the object's name
   * @param transfer OpenSharing's update, with the new owner's id
   * @param id the id of the object {@code transfer} returns
   */
  private <T> T transferOwnership(
      User newOwner, Class<?> entity, String name, Supplier<T> transfer, Function<T, String> id) {
    Lock ownerLock = ownerLock(entity, name);
    ownerLock.lock();
    try {
      AtomicReference<UUID> object = new AtomicReference<>();
      return updateWithOwnerReload(
          newOwner.getEmail(),
          commitAttempted ->
              // UC's owner changes run at READ COMMITTED, where replacing the OWNER grants takes no
              // gap locks on MySQL.
              transactions.inTransaction(
                  false,
                  Connection.TRANSACTION_READ_COMMITTED,
                  em -> {
                    // OpenSharing reads the object before it locks the row. In one transaction it
                    // would keep that read through the wait for the lock, and not write a new owner
                    // that equals the owner it read, while the OWNER record here still moved.
                    lock(em, entity, name);
                    T transferred = transfer.get();
                    object.set(UUID.fromString(id.apply(transferred)));
                    ownership.updateOwner(
                        em.unwrap(Session.class),
                        object.get(),
                        newOwner.getEmail(),
                        commitAttempted);
                    return transferred;
                  }),
          () -> authorizer.loadOwner(object.get()));
    } finally {
      ownerLock.unlock();
    }
  }

  private Lock ownerLock(Class<?> entity, String name) {
    return ownerLocks[
        Math.floorMod(Objects.hash(entity, ObjectNames.normalize(name)), ownerLocks.length)];
  }

  /** Locks the row of the object called {@code name}, when there is one, as OpenSharing does. */
  private static void lock(EntityManager em, Class<?> entity, String name) {
    em.createQuery("select e from " + entity.getSimpleName() + " e where e.name = :name", entity)
        .setParameter("name", ObjectNames.normalize(name))
        .setLockMode(LockModeType.PESSIMISTIC_WRITE)
        .getResultList();
  }
}
