package io.unitycatalog.server.exception;

/** The credential kept on a storage cleanup task was deleted, so the cleanup can never succeed. */
public class CleanupCredentialDeletedException extends BaseException {
  public CleanupCredentialDeletedException(String errorMessage) {
    super(ErrorCode.FAILED_PRECONDITION, errorMessage);
  }
}
