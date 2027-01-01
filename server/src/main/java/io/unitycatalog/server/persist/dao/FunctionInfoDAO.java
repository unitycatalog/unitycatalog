package io.unitycatalog.server.persist.dao;

import io.unitycatalog.server.model.ColumnTypeName;
import io.unitycatalog.server.model.FunctionInfo;
import jakarta.persistence.CascadeType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.OneToMany;
import jakarta.persistence.OrderBy;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import java.util.List;
import java.util.UUID;
import lombok.AllArgsConstructor;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.experimental.SuperBuilder;
import org.hibernate.annotations.BatchSize;
import org.hibernate.annotations.DynamicUpdate;
import org.hibernate.annotations.SQLRestriction;

// Hibernate annotations
@Entity
@DynamicUpdate
@Table(
    name = "uc_functions",
    uniqueConstraints = {
      @UniqueConstraint(
          name = "uc_functions_schema_id_name_key",
          columnNames = {"schema_id", "name"})
    })
// Lombok annotations
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@EqualsAndHashCode(callSuper = true)
@SuperBuilder
public class FunctionInfoDAO extends IdentifiableDAO {
  @Column(name = "schema_id")
  private UUID schemaId;

  @Column(name = "comment", length = 65535)
  private String comment;

  @Column(name = "owner")
  private String owner;

  @Column(name = "created_at")
  private Long createdAt;

  @Column(name = "created_by")
  private String createdBy;

  @Column(name = "updated_at")
  private Long updatedAt;

  @Column(name = "updated_by")
  private String updatedBy;

  @Column(name = "data_type")
  private ColumnTypeName dataType;

  @Column(name = "full_data_type", length = 16777215)
  private String fullDataType;

  @Column(name = "external_language")
  private String externalLanguage;

  @Column(name = "is_deterministic")
  private Boolean isDeterministic;

  @Column(name = "is_null_call")
  private Boolean isNullCall;

  @Column(name = "parameter_style")
  private FunctionInfo.ParameterStyleEnum parameterStyle;

  @Column(name = "routine_body")
  private FunctionInfo.RoutineBodyEnum routineBody;

  // Text, not a large object, so PostgreSQL returns it with the row.
  @Column(name = "routine_definition", length = 16777215)
  private String routineDefinition;

  @Column(name = "sql_data_access")
  private FunctionInfo.SqlDataAccessEnum sqlDataAccess;

  @Column(name = "security_type")
  private FunctionInfo.SecurityTypeEnum securityType;

  @Column(name = "specific_name")
  private String specificName;

  // Batch both parameter collections at the listFunctions page cap. The 100 is a literal on
  // purpose: PagedListingHelper.DEFAULT_PAGE_SIZE is not a compile-time constant. A higher cap
  // would only mean more than one query per collection for a page.
  @OneToMany(mappedBy = "function", cascade = CascadeType.ALL, orphanRemoval = true)
  @BatchSize(size = 100)
  @SQLRestriction("input_or_return = 0")
  @OrderBy("position")
  private List<FunctionParameterInfoDAO> inputParams;

  @OneToMany(mappedBy = "function", cascade = CascadeType.ALL, orphanRemoval = true)
  @BatchSize(size = 100)
  @SQLRestriction("input_or_return = 1")
  @OrderBy("position")
  private List<FunctionParameterInfoDAO> returnParams;

  public static FunctionInfoDAO from(FunctionInfo functionInfo) {
    FunctionInfoDAO functionInfoDAO =
        FunctionInfoDAO.builder()
            .id(
                functionInfo.getFunctionId() != null
                    ? UUID.fromString(functionInfo.getFunctionId())
                    : null)
            .name(functionInfo.getName())
            .comment(functionInfo.getComment())
            .owner(functionInfo.getOwner())
            .createdAt(functionInfo.getCreatedAt())
            .createdBy(functionInfo.getCreatedBy())
            .updatedAt(functionInfo.getUpdatedAt())
            .updatedBy(functionInfo.getUpdatedBy())
            .dataType(functionInfo.getDataType())
            .fullDataType(functionInfo.getFullDataType())
            .externalLanguage(functionInfo.getExternalLanguage())
            .isDeterministic(functionInfo.getIsDeterministic())
            .isNullCall(functionInfo.getIsNullCall())
            .parameterStyle(functionInfo.getParameterStyle())
            .routineBody(functionInfo.getRoutineBody())
            .routineDefinition(functionInfo.getRoutineDefinition())
            .sqlDataAccess(functionInfo.getSqlDataAccess())
            .securityType(functionInfo.getSecurityType())
            .specificName(functionInfo.getSpecificName())
            .inputParams(
                FunctionParameterInfoDAO.from(
                    functionInfo.getInputParams(),
                    FunctionParameterInfoDAO.InputOrReturnEnum.INPUT))
            .returnParams(
                FunctionParameterInfoDAO.from(
                    functionInfo.getReturnParams(),
                    FunctionParameterInfoDAO.InputOrReturnEnum.RETURN))
            .build();
    for (FunctionParameterInfoDAO inputParam : functionInfoDAO.inputParams) {
      inputParam.setFunction(functionInfoDAO);
    }
    for (FunctionParameterInfoDAO returnParam : functionInfoDAO.returnParams) {
      returnParam.setFunction(functionInfoDAO);
    }
    return functionInfoDAO;
  }

  public FunctionInfo toFunctionInfo() {
    FunctionInfo functionInfo =
        new FunctionInfo()
            .functionId(getId().toString())
            .name(getName())
            .comment(comment)
            .owner(owner)
            .createdAt(createdAt)
            .createdBy(createdBy)
            .updatedAt(updatedAt)
            .updatedBy(updatedBy)
            .dataType(dataType)
            .fullDataType(fullDataType)
            .externalLanguage(externalLanguage)
            .isDeterministic(isDeterministic)
            .isNullCall(isNullCall)
            .parameterStyle(parameterStyle)
            .routineBody(routineBody)
            .routineDefinition(routineDefinition)
            .sqlDataAccess(sqlDataAccess)
            .securityType(securityType)
            .specificName(specificName);
    if (!inputParams.isEmpty()) {
      functionInfo.inputParams(FunctionParameterInfoDAO.toFunctionParameterInfos(inputParams));
    }
    if (!returnParams.isEmpty()) {
      functionInfo.returnParams(FunctionParameterInfoDAO.toFunctionParameterInfos(returnParams));
    }
    return functionInfo;
  }
}
