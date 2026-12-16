package io.unitycatalog.server.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

import io.unitycatalog.server.exception.BaseException;
import io.unitycatalog.server.exception.ErrorCode;
import io.unitycatalog.server.model.PermissionsChange;
import io.unitycatalog.server.model.Privilege;
import io.unitycatalog.server.model.SecurableType;
import java.util.List;
import org.junit.jupiter.api.Test;

class DomainPrivilegeValidationTest {
  private static void validate(SecurableType type, Privilege privilege) {
    PermissionService.validateAddedPrivileges(
        type, List.of(new PermissionsChange().principal("reader").add(List.of(privilege))));
  }

  @Test
  void permitsOnlyTheSpecifiedNewGrants() {
    assertThatCode(() -> validate(SecurableType.METASTORE, Privilege.CREATE_DOMAIN))
        .doesNotThrowAnyException();
    for (SecurableType type :
        List.of(
            SecurableType.CATALOG,
            SecurableType.SCHEMA,
            SecurableType.TABLE,
            SecurableType.FUNCTION)) {
      assertThatCode(() -> validate(type, Privilege.APPLY_TAG))
          .as(type.toString())
          .doesNotThrowAnyException();
    }
    for (Privilege privilege : List.of(Privilege.MODIFY, Privilege.MANAGE)) {
      assertThatCode(() -> validate(SecurableType.DOMAIN, privilege))
          .as(privilege.toString())
          .doesNotThrowAnyException();
    }
  }

  @Test
  void rejectsNewPrivilegesAtOtherScopesAndMetadataOnDomains() {
    for (Privilege privilege :
        List.of(
            Privilege.CREATE_DOMAIN,
            Privilege.APPLY_TAG,
            Privilege.READ_METADATA,
            Privilege.SELECT)) {
      assertThatExceptionOfType(BaseException.class)
          .isThrownBy(() -> validate(SecurableType.DOMAIN, privilege))
          .satisfies(
              error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    }
    assertThatExceptionOfType(BaseException.class)
        .isThrownBy(() -> validate(SecurableType.CATALOG, Privilege.CREATE_DOMAIN))
        .satisfies(error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
    assertThatExceptionOfType(BaseException.class)
        .isThrownBy(() -> validate(SecurableType.REGISTERED_MODEL, Privilege.APPLY_TAG))
        .satisfies(error -> assertThat(error.getErrorCode()).isEqualTo(ErrorCode.INVALID_ARGUMENT));
  }
}
