//! Strongly typed ontology schema: value types, shared properties, structs,
//! interfaces, instance validation, and action submission criteria.
//!
//! These types are additive on [`OntologyDefinition`]. Older packs and stored
//! snapshots that omit the new collections deserialize as empty lists.
//! Callers such as ontology branch or proposal workflows can reuse this module
//! without depending on HTTP handlers.

use std::collections::{HashMap, HashSet};

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::ontology_layer::{
    ActionParam, ActionType, ObjectType, OntologyDefinition, PropertySpec, PropertyType,
};

/// One schema or instance problem, with a JSON-like path a pack author can fix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaIssue {
    pub path: String,
    pub code: String,
    pub message: String,
}

impl SchemaIssue {
    pub fn new(
        path: impl Into<String>,
        code: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            path: path.into(),
            code: code.into(),
            message: message.into(),
        }
    }
}

/// Result of validating an ontology document or an object instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SchemaReport {
    pub valid: bool,
    pub issues: Vec<SchemaIssue>,
}

impl SchemaReport {
    pub fn ok() -> Self {
        Self {
            valid: true,
            issues: Vec::new(),
        }
    }

    pub fn from_issues(issues: Vec<SchemaIssue>) -> Self {
        Self {
            valid: issues.is_empty(),
            issues,
        }
    }

    /// Single actionable error string for pack load, store upsert, and HTTP 400.
    pub fn error_message(&self) -> String {
        if self.valid {
            return String::new();
        }
        let mut lines = vec![format!(
            "ontology schema is invalid ({} issue{})",
            self.issues.len(),
            if self.issues.len() == 1 { "" } else { "s" }
        )];
        for issue in &self.issues {
            lines.push(format!(
                "- {} [{}]: {}",
                issue.path, issue.code, issue.message
            ));
        }
        lines.join("\n")
    }
}

/// Reusable constrained scalar type, shared across properties and parameters.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ValueType {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: String,
    pub base_type: PropertyType,
    #[serde(default)]
    pub constraints: ValueConstraints,
}

/// Constraints applied by a [`ValueType`]. Empty constraints mean "base type only".
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ValueConstraints {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_length: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_length: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_values: Vec<String>,
}

/// Property metadata reused by multiple object types. Instance data stays local.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SharedProperty {
    pub id: String,
    pub spec: PropertySpec,
}

/// Named group of fields stored as one property value. Nested structs are rejected.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StructType {
    pub id: String,
    pub label: String,
    #[serde(default)]
    pub description: String,
    pub fields: Vec<PropertySpec>,
}

/// Polymorphic contract that object types can implement.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InterfaceType {
    pub id: String,
    pub iri: String,
    pub label: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub properties: Vec<PropertySpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub shared_properties: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extends: Vec<String>,
    /// Link constraints that implementers must satisfy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<InterfaceLink>,
}

/// Link constraint declared by an interface. Implementers must expose a matching link type.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct InterfaceLink {
    pub id: String,
    pub target: String,
    pub cardinality: crate::knowledge_graph::ontology_layer::Cardinality,
}

/// Optional role gates on a type. Empty lists keep the legacy claims-only contract.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TypePermissions {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub view_roles: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub edit_roles: Vec<String>,
}

impl TypePermissions {
    pub fn is_empty(&self) -> bool {
        self.view_roles.is_empty() && self.edit_roles.is_empty()
    }

    pub fn allows_edit(&self, roles: &[String], platform_admin_role: &str) -> bool {
        Self::allows(&self.edit_roles, roles, platform_admin_role)
    }

    pub fn allows_view(&self, roles: &[String], platform_admin_role: &str) -> bool {
        Self::allows(&self.view_roles, roles, platform_admin_role)
    }

    fn allows(required: &[String], roles: &[String], platform_admin_role: &str) -> bool {
        if required.is_empty() {
            return true;
        }
        roles.iter().any(|role| {
            role == platform_admin_role || required.iter().any(|allowed| allowed == role)
        })
    }
}

/// Comparison used by a parameter submission condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CompareOp {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
    Matches,
    In,
    IsEmpty,
    IsNotEmpty,
}

/// Condition that must hold before an action may run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SubmissionCriterion {
    All {
        criteria: Vec<SubmissionCriterion>,
        #[serde(default)]
        failure_message: String,
    },
    Any {
        criteria: Vec<SubmissionCriterion>,
        #[serde(default)]
        failure_message: String,
    },
    Not {
        criterion: Box<SubmissionCriterion>,
        #[serde(default)]
        failure_message: String,
    },
    Param {
        param: String,
        op: CompareOp,
        #[serde(default)]
        value: Value,
        #[serde(default)]
        failure_message: String,
    },
    CurrentUser {
        field: UserField,
        op: CompareOp,
        #[serde(default)]
        value: Value,
        #[serde(default)]
        failure_message: String,
    },
    ObjectProperty {
        property: String,
        op: CompareOp,
        #[serde(default)]
        value: Value,
        #[serde(default)]
        failure_message: String,
    },
}

/// Verified caller attribute inspected by a `current_user` criterion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UserField {
    ActorId,
    TenantId,
    ProjectId,
    Role,
}

/// Runtime facts used to evaluate submission criteria. HTTP handlers fill this
/// from verified claims; preview workflows can reuse the same shape.
#[derive(Debug, Clone, Default)]
pub struct SubmissionContext {
    pub actor_id: String,
    pub tenant_id: String,
    pub project_id: String,
    pub roles: Vec<String>,
    pub object_properties: Map<String, Value>,
}

impl SubmissionContext {
    pub fn from_claims_and_roles(
        actor_id: impl Into<String>,
        tenant_id: impl Into<String>,
        project_id: impl Into<String>,
        roles: Vec<String>,
    ) -> Self {
        Self {
            actor_id: actor_id.into(),
            tenant_id: tenant_id.into(),
            project_id: project_id.into(),
            roles,
            object_properties: Map::new(),
        }
    }
}

/// Parse a JSON ontology document and validate it. Errors name the field to fix.
pub fn parse_and_validate_ontology(json: &str) -> Result<OntologyDefinition, String> {
    let def: OntologyDefinition = serde_json::from_str(json).map_err(|e| {
        format!(
            "ontology JSON could not be parsed at line {}, column {}: {e}. Check commas, quotes, and field names.",
            e.line(),
            e.column()
        )
    })?;
    let report = validate_ontology(&def);
    if report.valid {
        Ok(def)
    } else {
        Err(report.error_message())
    }
}

/// Prefix a schema error with the pack-relative file a loader should edit.
pub fn pack_schema_error(schema_rel: &str, detail: &str) -> String {
    format!(
        "ontology schema `{schema_rel}` failed validation:\n{detail}\nFix the named path in `{schema_rel}` and reload the pack."
    )
}

/// Validate identifiers, references, constraints, interfaces, and action criteria.
pub fn validate_ontology(def: &OntologyDefinition) -> SchemaReport {
    let mut issues = Vec::new();
    if def.domain.trim().is_empty() {
        issues.push(SchemaIssue::new(
            "domain",
            "empty_domain",
            "domain must be a non-empty identifier",
        ));
    }

    collect_duplicate_ids(
        def.value_types.iter().map(|item| item.id.as_str()),
        "value_types",
        &mut issues,
    );
    collect_duplicate_ids(
        def.shared_properties.iter().map(|item| item.id.as_str()),
        "shared_properties",
        &mut issues,
    );
    collect_duplicate_ids(
        def.structs.iter().map(|item| item.id.as_str()),
        "structs",
        &mut issues,
    );
    collect_duplicate_ids(
        def.interfaces.iter().map(|item| item.id.as_str()),
        "interfaces",
        &mut issues,
    );
    collect_duplicate_ids(
        def.object_types.iter().map(|item| item.id.as_str()),
        "object_types",
        &mut issues,
    );
    collect_duplicate_ids(
        def.link_types.iter().map(|item| item.id.as_str()),
        "link_types",
        &mut issues,
    );
    collect_duplicate_ids(
        def.action_types.iter().map(|item| item.id.as_str()),
        "action_types",
        &mut issues,
    );
    collect_duplicate_ids(
        def.functions.iter().map(|item| item.id.as_str()),
        "functions",
        &mut issues,
    );

    let value_types: HashMap<&str, &ValueType> = def
        .value_types
        .iter()
        .map(|item| (item.id.as_str(), item))
        .collect();
    let shared: HashMap<&str, &SharedProperty> = def
        .shared_properties
        .iter()
        .map(|item| (item.id.as_str(), item))
        .collect();
    let structs: HashMap<&str, &StructType> = def
        .structs
        .iter()
        .map(|item| (item.id.as_str(), item))
        .collect();
    let interfaces: HashMap<&str, &InterfaceType> = def
        .interfaces
        .iter()
        .map(|item| (item.id.as_str(), item))
        .collect();
    let object_ids: HashSet<&str> = def.object_types.iter().map(|o| o.id.as_str()).collect();

    for (index, value_type) in def.value_types.iter().enumerate() {
        validate_value_type_def(value_type, &format!("value_types[{index}]"), &mut issues);
    }
    for (index, shared_property) in def.shared_properties.iter().enumerate() {
        if shared_property.id.trim().is_empty() {
            issues.push(SchemaIssue::new(
                format!("shared_properties[{index}].id"),
                "empty_id",
                "shared property id must be non-empty",
            ));
        }
        validate_property_spec(
            &shared_property.spec,
            &format!("shared_properties[{index}].spec"),
            &value_types,
            &structs,
            &mut issues,
        );
    }
    for (index, struct_type) in def.structs.iter().enumerate() {
        let path = format!("structs[{index}]");
        if struct_type.id.trim().is_empty() {
            issues.push(SchemaIssue::new(
                format!("{path}.id"),
                "empty_id",
                "struct id must be non-empty",
            ));
        }
        if struct_type.fields.is_empty() {
            issues.push(SchemaIssue::new(
                format!("{path}.fields"),
                "empty_struct",
                format!(
                    "struct `{}` must declare at least one field",
                    struct_type.id
                ),
            ));
        }
        let mut field_names = HashSet::new();
        for (field_index, field) in struct_type.fields.iter().enumerate() {
            let field_path = format!("{path}.fields[{field_index}]");
            if !field_names.insert(field.name.as_str()) {
                issues.push(SchemaIssue::new(
                    format!("{field_path}.name"),
                    "duplicate_field",
                    format!("struct `{}` repeats field `{}`", struct_type.id, field.name),
                ));
            }
            if field.struct_type.is_some() {
                issues.push(SchemaIssue::new(
                    format!("{field_path}.struct_type"),
                    "nested_struct",
                    format!(
                        "struct `{}` field `{}` cannot itself be a struct",
                        struct_type.id, field.name
                    ),
                ));
            }
            validate_property_spec(field, &field_path, &value_types, &structs, &mut issues);
        }
    }

    for (index, interface) in def.interfaces.iter().enumerate() {
        validate_interface(
            interface,
            &format!("interfaces[{index}]"),
            &interfaces,
            &shared,
            &value_types,
            &structs,
            &object_ids,
            &mut issues,
        );
    }

    for (index, object) in def.object_types.iter().enumerate() {
        validate_object_type(
            object,
            &format!("object_types[{index}]"),
            def,
            &shared,
            &interfaces,
            &value_types,
            &structs,
            &mut issues,
        );
        validate_permissions(
            &object.permissions,
            &format!("object_types[{index}].permissions"),
            &mut issues,
        );
    }

    for (index, link) in def.link_types.iter().enumerate() {
        let path = format!("link_types[{index}]");
        if !object_ids.contains(link.source.as_str())
            && !interfaces.contains_key(link.source.as_str())
        {
            issues.push(SchemaIssue::new(
                format!("{path}.source"),
                "unknown_endpoint",
                format!(
                    "link `{}` source `{}` is not an object type or interface",
                    link.id, link.source
                ),
            ));
        }
        if !object_ids.contains(link.target.as_str())
            && !interfaces.contains_key(link.target.as_str())
        {
            issues.push(SchemaIssue::new(
                format!("{path}.target"),
                "unknown_endpoint",
                format!(
                    "link `{}` target `{}` is not an object type or interface",
                    link.id, link.target
                ),
            ));
        }
    }

    for (index, action) in def.action_types.iter().enumerate() {
        validate_action_type(
            def,
            action,
            &format!("action_types[{index}]"),
            &object_ids,
            &interfaces,
            &value_types,
            &mut issues,
        );
        validate_permissions(
            &action.permissions,
            &format!("action_types[{index}].permissions"),
            &mut issues,
        );
    }

    for (index, function) in def.functions.iter().enumerate() {
        if !object_ids.contains(function.applies_to.as_str())
            && !interfaces.contains_key(function.applies_to.as_str())
        {
            issues.push(SchemaIssue::new(
                format!("functions[{index}].applies_to"),
                "unknown_applies_to",
                format!(
                    "function `{}` applies_to `{}` is not an object type or interface",
                    function.id, function.applies_to
                ),
            ));
        }
    }

    SchemaReport::from_issues(issues)
}

/// Validate one object instance against its type, including value types and structs.
pub fn validate_object_instance(
    def: &OntologyDefinition,
    object_type_id: &str,
    instance: &Map<String, Value>,
) -> SchemaReport {
    let mut issues = Vec::new();
    let Some(object) = def
        .object_types
        .iter()
        .find(|item| item.id == object_type_id)
    else {
        issues.push(SchemaIssue::new(
            "object_type",
            "unknown_object_type",
            format!("object type `{object_type_id}` is not defined"),
        ));
        return SchemaReport::from_issues(issues);
    };
    let properties = match resolve_object_properties(def, object) {
        Ok(properties) => properties,
        Err(issue) => {
            issues.push(issue);
            return SchemaReport::from_issues(issues);
        }
    };
    for property in &properties {
        let path = format!("{object_type_id}.{}", property.name);
        match instance.get(&property.name) {
            None if property.required => issues.push(SchemaIssue::new(
                path,
                "required",
                format!("required property `{}` is missing", property.name),
            )),
            None => {}
            Some(value) => {
                if let Err(issue) = validate_property_value(def, property, value, &path) {
                    issues.push(issue);
                }
            }
        }
    }
    SchemaReport::from_issues(issues)
}

/// Check action parameters against declared types, value types, and submission criteria.
pub fn validate_action_submission(
    def: &OntologyDefinition,
    action: &ActionType,
    params: &Map<String, Value>,
) -> SchemaReport {
    validate_action_submission_with_context(def, action, params, &SubmissionContext::default())
}

/// Same as [`validate_action_submission`], with verified caller and object facts.
pub fn validate_action_submission_with_context(
    def: &OntologyDefinition,
    action: &ActionType,
    params: &Map<String, Value>,
    context: &SubmissionContext,
) -> SchemaReport {
    let mut issues = Vec::new();
    let value_types: HashMap<&str, &ValueType> = def
        .value_types
        .iter()
        .map(|item| (item.id.as_str(), item))
        .collect();

    for param in &action.parameters {
        let path = format!("params.{}", param.name);
        match params.get(&param.name) {
            None if param.required => issues.push(SchemaIssue::new(
                path,
                "required",
                format!("required parameter `{}` is missing", param.name),
            )),
            None => {}
            Some(value) if value.is_null() && param.required => issues.push(SchemaIssue::new(
                path,
                "required",
                format!("required parameter `{}` is null", param.name),
            )),
            Some(value) => {
                if let Err(message) = check_base_type(param.prop_type, value) {
                    issues.push(SchemaIssue::new(
                        path.clone(),
                        "type_mismatch",
                        format!("parameter `{}` {message}", param.name),
                    ));
                }
                if let Some(value_type_id) = param.value_type.as_deref() {
                    match value_types.get(value_type_id) {
                        Some(value_type) => {
                            if let Err(message) = check_value_type(value_type, value) {
                                issues.push(SchemaIssue::new(
                                    path,
                                    "value_type",
                                    format!(
                                        "parameter `{}` failed value type `{}`: {message}",
                                        param.name, value_type_id
                                    ),
                                ));
                            }
                        }
                        None => issues.push(SchemaIssue::new(
                            path,
                            "unknown_value_type",
                            format!(
                                "parameter `{}` references unknown value type `{value_type_id}`",
                                param.name
                            ),
                        )),
                    }
                }
            }
        }
    }

    if criteria_need_object_properties(action) && context.object_properties.is_empty() {
        issues.push(SchemaIssue::new(
            "submission_criteria",
            "object_properties_unavailable",
            "object property criteria are unavailable; load the target instance before submit",
        ));
    } else {
        for (index, criterion) in action.submission_criteria.iter().enumerate() {
            if let Err(message) = evaluate_criterion(criterion, params, context) {
                issues.push(SchemaIssue::new(
                    format!("submission_criteria[{index}]"),
                    "submission_criteria",
                    message,
                ));
            }
        }
    }
    SchemaReport::from_issues(issues)
}

/// Object types that implement `interface_id`, including types that implement an extending interface.
pub fn object_types_implementing<'a>(
    def: &'a OntologyDefinition,
    interface_id: &str,
) -> Vec<&'a ObjectType> {
    def.object_types
        .iter()
        .filter(|object| object_implements_interface(def, object, interface_id))
        .collect()
}

/// Resolve the concrete object type an action invocation targets.
///
/// Object-typed actions keep using `applies_to`. Interface-typed actions require
/// `object_type_hint` to name an implementer so preview and invoke can share the
/// same permission and property checks.
pub fn resolve_action_object_type<'a>(
    def: &'a OntologyDefinition,
    action: &ActionType,
    object_type_hint: Option<&str>,
) -> Result<&'a ObjectType, SchemaIssue> {
    if let Some(object) = def
        .object_types
        .iter()
        .find(|item| item.id == action.applies_to)
    {
        if let Some(hint) = object_type_hint.filter(|value| !value.is_empty()) {
            if hint != object.id {
                return Err(SchemaIssue::new(
                    "object_type",
                    "object_type_mismatch",
                    format!(
                        "action `{}` applies to `{}`, so object_type `{hint}` does not match",
                        action.id, object.id
                    ),
                ));
            }
        }
        return Ok(object);
    }
    if def
        .interfaces
        .iter()
        .any(|item| item.id == action.applies_to)
    {
        let Some(hint) = object_type_hint.filter(|value| !value.is_empty()) else {
            return Err(SchemaIssue::new(
                "object_type",
                "interface_target_required",
                format!(
                    "action `{}` applies to interface `{}`; provide object_type naming an implementing object type",
                    action.id, action.applies_to
                ),
            ));
        };
        let Some(object) = def.object_types.iter().find(|item| item.id == hint) else {
            return Err(SchemaIssue::new(
                "object_type",
                "unknown_object_type",
                format!("object type `{hint}` is not defined"),
            ));
        };
        if !object_implements_interface(def, object, &action.applies_to) {
            return Err(SchemaIssue::new(
                "object_type",
                "interface_not_implemented",
                format!(
                    "object type `{hint}` does not implement interface `{}`",
                    action.applies_to
                ),
            ));
        }
        return Ok(object);
    }
    Err(SchemaIssue::new(
        "applies_to",
        "unknown_applies_to",
        format!(
            "action `{}` applies_to `{}` is not an object type or interface",
            action.id, action.applies_to
        ),
    ))
}

fn object_implements_interface(
    def: &OntologyDefinition,
    object: &ObjectType,
    interface_id: &str,
) -> bool {
    object.implements.iter().any(|implemented| {
        implemented == interface_id || interface_extends_interface(def, implemented, interface_id)
    })
}

fn interface_extends_interface(def: &OntologyDefinition, child: &str, ancestor: &str) -> bool {
    let mut stack = vec![child.to_string()];
    let mut seen = HashSet::new();
    while let Some(current) = stack.pop() {
        if !seen.insert(current.clone()) {
            continue;
        }
        let Some(interface) = def.interfaces.iter().find(|item| item.id == current) else {
            continue;
        };
        for parent in &interface.extends {
            if parent == ancestor {
                return true;
            }
            stack.push(parent.clone());
        }
    }
    false
}

fn action_target_property_names(def: &OntologyDefinition, action: &ActionType) -> HashSet<String> {
    if let Some(object) = def
        .object_types
        .iter()
        .find(|item| item.id == action.applies_to)
    {
        return resolve_object_properties(def, object)
            .map(|properties| {
                properties
                    .into_iter()
                    .map(|property| property.name)
                    .collect()
            })
            .unwrap_or_default();
    }
    collect_interface_properties(def, &action.applies_to, &mut HashSet::new())
        .map(|properties| {
            properties
                .into_iter()
                .map(|property| property.name)
                .collect()
        })
        .unwrap_or_default()
}

fn validate_object_property_names(
    criterion: &SubmissionCriterion,
    path: &str,
    names: &HashSet<String>,
    issues: &mut Vec<SchemaIssue>,
) {
    match criterion {
        SubmissionCriterion::All { criteria, .. } | SubmissionCriterion::Any { criteria, .. } => {
            for (index, child) in criteria.iter().enumerate() {
                validate_object_property_names(
                    child,
                    &format!("{path}.criteria[{index}]"),
                    names,
                    issues,
                );
            }
        }
        SubmissionCriterion::Not { criterion, .. } => {
            validate_object_property_names(criterion, &format!("{path}.criterion"), names, issues);
        }
        SubmissionCriterion::ObjectProperty { property, .. } => {
            if !property.trim().is_empty() && !names.contains(property) {
                issues.push(SchemaIssue::new(
                    format!("{path}.property"),
                    "unknown_object_property",
                    format!(
                        "object property criterion references unknown property `{property}` on the action target"
                    ),
                ));
            }
        }
        SubmissionCriterion::Param { .. } | SubmissionCriterion::CurrentUser { .. } => {}
    }
}

/// True when any criterion inspects a live object property.
pub fn criteria_need_object_properties(action: &ActionType) -> bool {
    action
        .submission_criteria
        .iter()
        .any(criterion_needs_object_properties)
}

fn criterion_needs_object_properties(criterion: &SubmissionCriterion) -> bool {
    match criterion {
        SubmissionCriterion::All { criteria, .. } | SubmissionCriterion::Any { criteria, .. } => {
            criteria.iter().any(criterion_needs_object_properties)
        }
        SubmissionCriterion::Not { criterion, .. } => criterion_needs_object_properties(criterion),
        SubmissionCriterion::ObjectProperty { .. } => true,
        SubmissionCriterion::Param { .. } | SubmissionCriterion::CurrentUser { .. } => false,
    }
}

/// Resolve local properties plus referenced shared properties for an object type.
pub fn resolve_object_properties(
    def: &OntologyDefinition,
    object: &ObjectType,
) -> Result<Vec<PropertySpec>, SchemaIssue> {
    let mut properties = object.properties.clone();
    let mut seen: HashSet<String> = properties.iter().map(|p| p.name.clone()).collect();
    for shared_id in &object.shared_properties {
        let Some(shared) = def
            .shared_properties
            .iter()
            .find(|item| item.id == *shared_id)
        else {
            return Err(SchemaIssue::new(
                format!("object_types[{}].shared_properties", object.id),
                "unknown_shared_property",
                format!(
                    "object type `{}` references unknown shared property `{shared_id}`",
                    object.id
                ),
            ));
        };
        if !seen.insert(shared.spec.name.clone()) {
            return Err(SchemaIssue::new(
                format!("object_types[{}].shared_properties", object.id),
                "shared_property_conflict",
                format!(
                    "object type `{}` already defines property `{}` and cannot also import shared property `{shared_id}`",
                    object.id, shared.spec.name
                ),
            ));
        }
        properties.push(shared.spec.clone());
    }
    Ok(properties)
}

fn validate_value_type_def(value_type: &ValueType, path: &str, issues: &mut Vec<SchemaIssue>) {
    if value_type.id.trim().is_empty() {
        issues.push(SchemaIssue::new(
            format!("{path}.id"),
            "empty_id",
            "value type id must be non-empty",
        ));
    }
    let constraints = &value_type.constraints;
    if let (Some(min), Some(max)) = (constraints.min, constraints.max) {
        if min > max {
            issues.push(SchemaIssue::new(
                format!("{path}.constraints"),
                "invalid_range",
                format!(
                    "value type `{}` has min {min} greater than max {max}",
                    value_type.id
                ),
            ));
        }
    }
    if let (Some(min), Some(max)) = (constraints.min_length, constraints.max_length) {
        if min > max {
            issues.push(SchemaIssue::new(
                format!("{path}.constraints"),
                "invalid_length",
                format!(
                    "value type `{}` has min_length {min} greater than max_length {max}",
                    value_type.id
                ),
            ));
        }
    }
    if let Some(pattern) = constraints.pattern.as_deref() {
        if Regex::new(pattern).is_err() {
            issues.push(SchemaIssue::new(
                format!("{path}.constraints.pattern"),
                "invalid_pattern",
                format!(
                    "value type `{}` has an invalid regular expression `{pattern}`",
                    value_type.id
                ),
            ));
        }
    }
    if matches!(
        value_type.base_type,
        PropertyType::Boolean | PropertyType::DateTime
    ) && (constraints.min.is_some()
        || constraints.max.is_some()
        || constraints.pattern.is_some())
    {
        issues.push(SchemaIssue::new(
            format!("{path}.constraints"),
            "unsupported_constraint",
            format!(
                "value type `{}` uses constraints that do not apply to {:?}",
                value_type.id, value_type.base_type
            ),
        ));
    }
}

fn validate_property_spec(
    property: &PropertySpec,
    path: &str,
    value_types: &HashMap<&str, &ValueType>,
    structs: &HashMap<&str, &StructType>,
    issues: &mut Vec<SchemaIssue>,
) {
    if property.name.trim().is_empty() {
        issues.push(SchemaIssue::new(
            format!("{path}.name"),
            "empty_name",
            "property name must be non-empty",
        ));
    }
    if matches!(property.prop_type, PropertyType::Enum)
        && property.enum_values.is_empty()
        && property
            .value_type
            .as_deref()
            .and_then(|id| value_types.get(id))
            .map(|vt| vt.constraints.allowed_values.is_empty())
            .unwrap_or(true)
    {
        issues.push(SchemaIssue::new(
            format!("{path}.enum_values"),
            "empty_enum",
            format!(
                "enum property `{}` needs enum_values or a value type with allowed_values",
                property.name
            ),
        ));
    }
    if let Some(value_type_id) = property.value_type.as_deref() {
        match value_types.get(value_type_id) {
            Some(value_type) if value_type.base_type != property.prop_type => {
                issues.push(SchemaIssue::new(
                    format!("{path}.value_type"),
                    "value_type_mismatch",
                    format!(
                        "property `{}` type {:?} does not match value type `{}` base type {:?}",
                        property.name, property.prop_type, value_type_id, value_type.base_type
                    ),
                ));
            }
            None => issues.push(SchemaIssue::new(
                format!("{path}.value_type"),
                "unknown_value_type",
                format!(
                    "property `{}` references unknown value type `{value_type_id}`",
                    property.name
                ),
            )),
            Some(_) => {}
        }
    }
    if let Some(struct_id) = property.struct_type.as_deref() {
        if !structs.contains_key(struct_id) {
            issues.push(SchemaIssue::new(
                format!("{path}.struct_type"),
                "unknown_struct",
                format!(
                    "property `{}` references unknown struct `{struct_id}`",
                    property.name
                ),
            ));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_interface(
    interface: &InterfaceType,
    path: &str,
    interfaces: &HashMap<&str, &InterfaceType>,
    shared: &HashMap<&str, &SharedProperty>,
    value_types: &HashMap<&str, &ValueType>,
    structs: &HashMap<&str, &StructType>,
    object_ids: &HashSet<&str>,
    issues: &mut Vec<SchemaIssue>,
) {
    if interface.id.trim().is_empty() {
        issues.push(SchemaIssue::new(
            format!("{path}.id"),
            "empty_id",
            "interface id must be non-empty",
        ));
    }
    for parent in &interface.extends {
        if parent == &interface.id {
            issues.push(SchemaIssue::new(
                format!("{path}.extends"),
                "interface_cycle",
                format!("interface `{}` cannot extend itself", interface.id),
            ));
        } else if !interfaces.contains_key(parent.as_str()) {
            issues.push(SchemaIssue::new(
                format!("{path}.extends"),
                "unknown_interface",
                format!(
                    "interface `{}` extends unknown interface `{parent}`",
                    interface.id
                ),
            ));
        }
    }
    if interface_extends_cycle(interface.id.as_str(), interfaces) {
        issues.push(SchemaIssue::new(
            format!("{path}.extends"),
            "interface_cycle",
            format!(
                "interface `{}` participates in an extends cycle",
                interface.id
            ),
        ));
    }
    for shared_id in &interface.shared_properties {
        if !shared.contains_key(shared_id.as_str()) {
            issues.push(SchemaIssue::new(
                format!("{path}.shared_properties"),
                "unknown_shared_property",
                format!(
                    "interface `{}` references unknown shared property `{shared_id}`",
                    interface.id
                ),
            ));
        }
    }
    for (index, property) in interface.properties.iter().enumerate() {
        validate_property_spec(
            property,
            &format!("{path}.properties[{index}]"),
            value_types,
            structs,
            issues,
        );
    }
    let mut link_ids = HashSet::new();
    for (index, link) in interface.links.iter().enumerate() {
        let link_path = format!("{path}.links[{index}]");
        if link.id.trim().is_empty() {
            issues.push(SchemaIssue::new(
                format!("{link_path}.id"),
                "empty_id",
                format!(
                    "interface `{}` has a link constraint with an empty id",
                    interface.id
                ),
            ));
        } else if !link_ids.insert(link.id.as_str()) {
            issues.push(SchemaIssue::new(
                format!("{link_path}.id"),
                "duplicate_link",
                format!(
                    "interface `{}` repeats link constraint `{}`",
                    interface.id, link.id
                ),
            ));
        }
        if !object_ids.contains(link.target.as_str())
            && !interfaces.contains_key(link.target.as_str())
        {
            issues.push(SchemaIssue::new(
                format!("{link_path}.target"),
                "unknown_endpoint",
                format!(
                    "interface `{}` link `{}` target `{}` is not an object type or interface",
                    interface.id, link.id, link.target
                ),
            ));
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_object_type(
    object: &ObjectType,
    path: &str,
    def: &OntologyDefinition,
    shared: &HashMap<&str, &SharedProperty>,
    interfaces: &HashMap<&str, &InterfaceType>,
    value_types: &HashMap<&str, &ValueType>,
    structs: &HashMap<&str, &StructType>,
    issues: &mut Vec<SchemaIssue>,
) {
    if object.id.trim().is_empty() {
        issues.push(SchemaIssue::new(
            format!("{path}.id"),
            "empty_id",
            "object type id must be non-empty",
        ));
    }
    let mut names = HashSet::new();
    for (index, property) in object.properties.iter().enumerate() {
        if !names.insert(property.name.as_str()) {
            issues.push(SchemaIssue::new(
                format!("{path}.properties[{index}].name"),
                "duplicate_property",
                format!(
                    "object type `{}` repeats property `{}`",
                    object.id, property.name
                ),
            ));
        }
        validate_property_spec(
            property,
            &format!("{path}.properties[{index}]"),
            value_types,
            structs,
            issues,
        );
    }
    for shared_id in &object.shared_properties {
        if !shared.contains_key(shared_id.as_str()) {
            issues.push(SchemaIssue::new(
                format!("{path}.shared_properties"),
                "unknown_shared_property",
                format!(
                    "object type `{}` references unknown shared property `{shared_id}`",
                    object.id
                ),
            ));
        }
    }
    match resolve_object_properties(def, object) {
        Ok(properties) => {
            // Legacy HTTP upserts may post an object type whose primary_key is
            // not yet listed in `properties`. Keep that contract; pack authors
            // should still declare the key as a real property.
            for interface_id in &object.implements {
                match interfaces.get(interface_id.as_str()) {
                    None => issues.push(SchemaIssue::new(
                        format!("{path}.implements"),
                        "unknown_interface",
                        format!(
                            "object type `{}` implements unknown interface `{interface_id}`",
                            object.id
                        ),
                    )),
                    Some(_) => {
                        if let Err(message) =
                            check_interface_implementation(def, object, interface_id, &properties)
                        {
                            issues.push(SchemaIssue::new(
                                format!("{path}.implements"),
                                "interface_mismatch",
                                message,
                            ));
                        }
                    }
                }
            }
        }
        Err(issue) => issues.push(issue),
    }
}

fn validate_action_type(
    def: &OntologyDefinition,
    action: &ActionType,
    path: &str,
    object_ids: &HashSet<&str>,
    interfaces: &HashMap<&str, &InterfaceType>,
    value_types: &HashMap<&str, &ValueType>,
    issues: &mut Vec<SchemaIssue>,
) {
    if !object_ids.contains(action.applies_to.as_str())
        && !interfaces.contains_key(action.applies_to.as_str())
    {
        issues.push(SchemaIssue::new(
            format!("{path}.applies_to"),
            "unknown_applies_to",
            format!(
                "action `{}` applies_to `{}` is not an object type or interface",
                action.id, action.applies_to
            ),
        ));
    }
    let mut param_names = HashSet::new();
    for (index, param) in action.parameters.iter().enumerate() {
        if !param_names.insert(param.name.as_str()) {
            issues.push(SchemaIssue::new(
                format!("{path}.parameters[{index}].name"),
                "duplicate_parameter",
                format!("action `{}` repeats parameter `{}`", action.id, param.name),
            ));
        }
        if let Some(value_type_id) = param.value_type.as_deref() {
            match value_types.get(value_type_id) {
                Some(value_type) if value_type.base_type != param.prop_type => {
                    issues.push(SchemaIssue::new(
                        format!("{path}.parameters[{index}].value_type"),
                        "value_type_mismatch",
                        format!(
                            "parameter `{}` type {:?} does not match value type `{}`",
                            param.name, param.prop_type, value_type_id
                        ),
                    ));
                }
                None => issues.push(SchemaIssue::new(
                    format!("{path}.parameters[{index}].value_type"),
                    "unknown_value_type",
                    format!(
                        "parameter `{}` references unknown value type `{value_type_id}`",
                        param.name
                    ),
                )),
                Some(_) => {}
            }
        }
    }
    let target_properties = action_target_property_names(def, action);
    for (index, criterion) in action.submission_criteria.iter().enumerate() {
        let criterion_path = format!("{path}.submission_criteria[{index}]");
        validate_criterion_shape(criterion, &criterion_path, &param_names, issues);
        validate_object_property_names(criterion, &criterion_path, &target_properties, issues);
    }
}

fn validate_criterion_shape(
    criterion: &SubmissionCriterion,
    path: &str,
    params: &HashSet<&str>,
    issues: &mut Vec<SchemaIssue>,
) {
    match criterion {
        SubmissionCriterion::All { criteria, .. } | SubmissionCriterion::Any { criteria, .. } => {
            if criteria.is_empty() {
                issues.push(SchemaIssue::new(
                    path,
                    "empty_criteria",
                    "all/any submission criteria must contain at least one child",
                ));
            }
            for (index, child) in criteria.iter().enumerate() {
                validate_criterion_shape(
                    child,
                    &format!("{path}.criteria[{index}]"),
                    params,
                    issues,
                );
            }
        }
        SubmissionCriterion::Not { criterion, .. } => {
            validate_criterion_shape(criterion, &format!("{path}.criterion"), params, issues);
        }
        SubmissionCriterion::Param {
            param, op, value, ..
        } => {
            if !params.contains(param.as_str()) {
                issues.push(SchemaIssue::new(
                    format!("{path}.param"),
                    "unknown_parameter",
                    format!("submission criterion references unknown parameter `{param}`"),
                ));
            }
            if matches!(op, CompareOp::Matches) {
                match value.as_str() {
                    Some(pattern) if Regex::new(pattern).is_ok() => {}
                    Some(pattern) => issues.push(SchemaIssue::new(
                        format!("{path}.value"),
                        "invalid_pattern",
                        format!("matches criterion has invalid regular expression `{pattern}`"),
                    )),
                    None => issues.push(SchemaIssue::new(
                        format!("{path}.value"),
                        "invalid_pattern",
                        "matches criterion requires a string regular expression",
                    )),
                }
            }
            if matches!(op, CompareOp::In) && !value.is_array() {
                issues.push(SchemaIssue::new(
                    format!("{path}.value"),
                    "invalid_in_list",
                    "in criterion requires an array value",
                ));
            }
        }
        SubmissionCriterion::CurrentUser { op, value, .. } => {
            validate_compare_shape(op, value, path, issues);
        }
        SubmissionCriterion::ObjectProperty {
            property,
            op,
            value,
            ..
        } => {
            if property.trim().is_empty() {
                issues.push(SchemaIssue::new(
                    format!("{path}.property"),
                    "empty_name",
                    "object property criterion must name a property",
                ));
            }
            validate_compare_shape(op, value, path, issues);
        }
    }
}

fn validate_permissions(permissions: &TypePermissions, path: &str, issues: &mut Vec<SchemaIssue>) {
    for (field, roles) in [
        ("view_roles", permissions.view_roles.as_slice()),
        ("edit_roles", permissions.edit_roles.as_slice()),
    ] {
        for (index, role) in roles.iter().enumerate() {
            if role.trim().is_empty() {
                issues.push(SchemaIssue::new(
                    format!("{path}.{field}[{index}]"),
                    "empty_role",
                    format!("{field} entries must be non-empty role names"),
                ));
            }
        }
    }
}

fn validate_compare_shape(
    op: &CompareOp,
    value: &Value,
    path: &str,
    issues: &mut Vec<SchemaIssue>,
) {
    if matches!(op, CompareOp::Matches) {
        match value.as_str() {
            Some(pattern) if Regex::new(pattern).is_ok() => {}
            Some(pattern) => issues.push(SchemaIssue::new(
                format!("{path}.value"),
                "invalid_pattern",
                format!("matches criterion has invalid regular expression `{pattern}`"),
            )),
            None => issues.push(SchemaIssue::new(
                format!("{path}.value"),
                "invalid_pattern",
                "matches criterion requires a string regular expression",
            )),
        }
    }
    if matches!(op, CompareOp::In) && !value.is_array() {
        issues.push(SchemaIssue::new(
            format!("{path}.value"),
            "invalid_in_list",
            "in criterion requires an array value",
        ));
    }
}

fn check_interface_implementation(
    def: &OntologyDefinition,
    object: &ObjectType,
    interface_id: &str,
    object_properties: &[PropertySpec],
) -> Result<(), String> {
    let required = collect_interface_properties(def, interface_id, &mut HashSet::new())?;
    for required_property in required {
        let Some(actual) = object_properties
            .iter()
            .find(|property| property.name == required_property.name)
        else {
            return Err(format!(
                "object type `{}` implements `{interface_id}` but is missing property `{}`",
                object.id, required_property.name
            ));
        };
        if actual.prop_type != required_property.prop_type {
            return Err(format!(
                "object type `{}` property `{}` type {:?} does not match interface `{interface_id}` type {:?}",
                object.id, actual.name, actual.prop_type, required_property.prop_type
            ));
        }
        if required_property.required && !actual.required {
            return Err(format!(
                "object type `{}` property `{}` must be required to implement `{interface_id}`",
                object.id, actual.name
            ));
        }
    }
    let required_links = collect_interface_links(def, interface_id, &mut HashSet::new())?;
    for required_link in required_links {
        let matched = def.link_types.iter().any(|link| {
            link.id == required_link.id
                && (link.source == object.id
                    || object.implements.iter().any(|id| id == &link.source))
                && link.target == required_link.target
                && link.cardinality == required_link.cardinality
        });
        if !matched {
            return Err(format!(
                "object type `{}` implements `{interface_id}` but is missing link `{}` to `{}` ({:?})",
                object.id, required_link.id, required_link.target, required_link.cardinality
            ));
        }
    }
    Ok(())
}

fn collect_interface_links(
    def: &OntologyDefinition,
    interface_id: &str,
    visiting: &mut HashSet<String>,
) -> Result<Vec<InterfaceLink>, String> {
    if !visiting.insert(interface_id.to_string()) {
        return Err(format!(
            "interface `{interface_id}` participates in an extends cycle"
        ));
    }
    let Some(interface) = def.interfaces.iter().find(|item| item.id == interface_id) else {
        return Err(format!("interface `{interface_id}` is not defined"));
    };
    let mut links = Vec::new();
    for parent in &interface.extends {
        links.extend(collect_interface_links(def, parent, visiting)?);
    }
    links.extend(interface.links.clone());
    visiting.remove(interface_id);
    Ok(links)
}

fn collect_interface_properties(
    def: &OntologyDefinition,
    interface_id: &str,
    visiting: &mut HashSet<String>,
) -> Result<Vec<PropertySpec>, String> {
    if !visiting.insert(interface_id.to_string()) {
        return Err(format!(
            "interface `{interface_id}` participates in an extends cycle"
        ));
    }
    let Some(interface) = def.interfaces.iter().find(|item| item.id == interface_id) else {
        return Err(format!("interface `{interface_id}` is not defined"));
    };
    let mut properties = Vec::new();
    for parent in &interface.extends {
        properties.extend(collect_interface_properties(def, parent, visiting)?);
    }
    for shared_id in &interface.shared_properties {
        let Some(shared) = def
            .shared_properties
            .iter()
            .find(|item| item.id == *shared_id)
        else {
            return Err(format!(
                "interface `{interface_id}` references unknown shared property `{shared_id}`"
            ));
        };
        properties.push(shared.spec.clone());
    }
    properties.extend(interface.properties.clone());
    visiting.remove(interface_id);
    Ok(properties)
}

fn interface_extends_cycle(start: &str, interfaces: &HashMap<&str, &InterfaceType>) -> bool {
    fn walk<'a>(
        current: &'a str,
        interfaces: &HashMap<&'a str, &'a InterfaceType>,
        stack: &mut HashSet<&'a str>,
        seen: &mut HashSet<&'a str>,
    ) -> bool {
        if !stack.insert(current) {
            return true;
        }
        if !seen.insert(current) {
            stack.remove(current);
            return false;
        }
        if let Some(interface) = interfaces.get(current) {
            for parent in &interface.extends {
                if walk(parent.as_str(), interfaces, stack, seen) {
                    return true;
                }
            }
        }
        stack.remove(current);
        false
    }
    walk(start, interfaces, &mut HashSet::new(), &mut HashSet::new())
}

fn validate_property_value(
    def: &OntologyDefinition,
    property: &PropertySpec,
    value: &Value,
    path: &str,
) -> Result<(), SchemaIssue> {
    if let Some(struct_id) = property.struct_type.as_deref() {
        return validate_struct_value(def, struct_id, value, path);
    }
    check_base_type(property.prop_type, value).map_err(|message| {
        SchemaIssue::new(
            path,
            "type_mismatch",
            format!("property `{}` {message}", property.name),
        )
    })?;
    if matches!(property.prop_type, PropertyType::Enum) {
        let allowed = if !property.enum_values.is_empty() {
            property.enum_values.clone()
        } else {
            property
                .value_type
                .as_deref()
                .and_then(|id| def.value_types.iter().find(|item| item.id == id))
                .map(|item| item.constraints.allowed_values.clone())
                .unwrap_or_default()
        };
        if let Some(text) = value.as_str() {
            if !allowed.iter().any(|item| item == text) {
                return Err(SchemaIssue::new(
                    path,
                    "enum",
                    format!(
                        "property `{}` value `{text}` is not one of [{}]",
                        property.name,
                        allowed.join(", ")
                    ),
                ));
            }
        }
    }
    if let Some(value_type_id) = property.value_type.as_deref() {
        let Some(value_type) = def.value_types.iter().find(|item| item.id == value_type_id) else {
            return Err(SchemaIssue::new(
                path,
                "unknown_value_type",
                format!(
                    "property `{}` references unknown value type `{value_type_id}`",
                    property.name
                ),
            ));
        };
        check_value_type(value_type, value).map_err(|message| {
            SchemaIssue::new(
                path,
                "value_type",
                format!(
                    "property `{}` failed value type `{}`: {message}",
                    property.name, value_type_id
                ),
            )
        })?;
    }
    Ok(())
}

fn validate_struct_value(
    def: &OntologyDefinition,
    struct_id: &str,
    value: &Value,
    path: &str,
) -> Result<(), SchemaIssue> {
    let Some(struct_type) = def.structs.iter().find(|item| item.id == struct_id) else {
        return Err(SchemaIssue::new(
            path,
            "unknown_struct",
            format!("unknown struct `{struct_id}`"),
        ));
    };
    let Some(object) = value.as_object() else {
        return Err(SchemaIssue::new(
            path,
            "type_mismatch",
            format!("struct `{struct_id}` value must be an object"),
        ));
    };
    for field in &struct_type.fields {
        let field_path = format!("{path}.{}", field.name);
        match object.get(&field.name) {
            None if field.required => {
                return Err(SchemaIssue::new(
                    field_path,
                    "required",
                    format!(
                        "struct `{struct_id}` required field `{}` is missing",
                        field.name
                    ),
                ));
            }
            None => {}
            Some(field_value) => validate_property_value(def, field, field_value, &field_path)?,
        }
    }
    Ok(())
}

fn check_base_type(prop_type: PropertyType, value: &Value) -> Result<(), String> {
    let ok = match prop_type {
        PropertyType::String | PropertyType::Text | PropertyType::Enum | PropertyType::DateTime => {
            value.is_string()
        }
        PropertyType::Integer => value.as_i64().is_some() || value.as_u64().is_some(),
        PropertyType::Number => value.is_number(),
        PropertyType::Boolean => value.is_boolean(),
    };
    if ok {
        Ok(())
    } else {
        Err(format!(
            "expected {prop_type:?}, got {}",
            json_type_name(value)
        ))
    }
}

fn check_value_type(value_type: &ValueType, value: &Value) -> Result<(), String> {
    check_base_type(value_type.base_type, value)?;
    let constraints = &value_type.constraints;
    if let Some(number) = value.as_f64() {
        if let Some(min) = constraints.min {
            if number < min {
                return Err(format!("value {number} is below min {min}"));
            }
        }
        if let Some(max) = constraints.max {
            if number > max {
                return Err(format!("value {number} is above max {max}"));
            }
        }
    }
    if let Some(text) = value.as_str() {
        let len = text.chars().count();
        if let Some(min) = constraints.min_length {
            if len < min {
                return Err(format!("length {len} is below min_length {min}"));
            }
        }
        if let Some(max) = constraints.max_length {
            if len > max {
                return Err(format!("length {len} is above max_length {max}"));
            }
        }
        if let Some(pattern) = constraints.pattern.as_deref() {
            let regex = Regex::new(pattern).map_err(|_| "stored pattern is invalid".to_string())?;
            if !regex.is_match(text) {
                return Err(format!("value does not match pattern `{pattern}`"));
            }
        }
        if !constraints.allowed_values.is_empty()
            && !constraints.allowed_values.iter().any(|item| item == text)
        {
            return Err(format!(
                "value `{text}` is not in allowed_values [{}]",
                constraints.allowed_values.join(", ")
            ));
        }
    }
    Ok(())
}

fn evaluate_criterion(
    criterion: &SubmissionCriterion,
    params: &Map<String, Value>,
    context: &SubmissionContext,
) -> Result<(), String> {
    match criterion {
        SubmissionCriterion::All {
            criteria,
            failure_message,
        } => {
            for child in criteria {
                if evaluate_criterion(child, params, context).is_err() {
                    return Err(default_failure(
                        failure_message,
                        "not all submission criteria were met",
                    ));
                }
            }
            Ok(())
        }
        SubmissionCriterion::Any {
            criteria,
            failure_message,
        } => {
            if criteria
                .iter()
                .any(|child| evaluate_criterion(child, params, context).is_ok())
            {
                Ok(())
            } else {
                Err(default_failure(
                    failure_message,
                    "none of the alternative submission criteria were met",
                ))
            }
        }
        SubmissionCriterion::Not {
            criterion,
            failure_message,
        } => {
            if evaluate_criterion(criterion, params, context).is_ok() {
                Err(default_failure(
                    failure_message,
                    "a forbidden submission condition was met",
                ))
            } else {
                Ok(())
            }
        }
        SubmissionCriterion::Param {
            param,
            op,
            value,
            failure_message,
        } => {
            let actual = params.get(param);
            let passed = compare_param(actual, *op, value)?;
            if passed {
                Ok(())
            } else {
                Err(default_failure(
                    failure_message,
                    &format!("parameter `{param}` failed `{op:?}` check"),
                ))
            }
        }
        SubmissionCriterion::CurrentUser {
            field,
            op,
            value,
            failure_message,
        } => {
            let passed = match field {
                UserField::Role => compare_roles(&context.roles, *op, value)?,
                UserField::ActorId => {
                    compare_param(Some(&Value::String(context.actor_id.clone())), *op, value)?
                }
                UserField::TenantId => {
                    compare_param(Some(&Value::String(context.tenant_id.clone())), *op, value)?
                }
                UserField::ProjectId => {
                    compare_param(Some(&Value::String(context.project_id.clone())), *op, value)?
                }
            };
            if passed {
                Ok(())
            } else {
                Err(default_failure(
                    failure_message,
                    &format!("current user `{field:?}` failed `{op:?}` check"),
                ))
            }
        }
        SubmissionCriterion::ObjectProperty {
            property,
            op,
            value,
            failure_message,
        } => {
            if context.object_properties.is_empty() {
                return Err(default_failure(
                    failure_message,
                    &format!(
                        "object property `{property}` is unavailable; load the target instance before submit"
                    ),
                ));
            }
            let actual = context.object_properties.get(property);
            let passed = compare_param(actual, *op, value)?;
            if passed {
                Ok(())
            } else {
                Err(default_failure(
                    failure_message,
                    &format!("object property `{property}` failed `{op:?}` check"),
                ))
            }
        }
    }
}

fn compare_roles(roles: &[String], op: CompareOp, expected: &Value) -> Result<bool, String> {
    match op {
        CompareOp::IsEmpty => Ok(roles.is_empty()),
        CompareOp::IsNotEmpty => Ok(!roles.is_empty()),
        CompareOp::Eq => Ok(expected
            .as_str()
            .is_some_and(|role| roles.iter().any(|held| held == role))),
        CompareOp::Ne => Ok(expected
            .as_str()
            .is_some_and(|role| roles.iter().all(|held| held != role))),
        CompareOp::In => {
            let Some(list) = expected.as_array() else {
                return Err("in criterion requires an array value".into());
            };
            Ok(roles.iter().any(|held| {
                list.iter()
                    .any(|item| item.as_str().is_some_and(|role| role == held))
            }))
        }
        _ => Err("role checks support eq, ne, in, is_empty, and is_not_empty".into()),
    }
}

fn compare_param(actual: Option<&Value>, op: CompareOp, expected: &Value) -> Result<bool, String> {
    match op {
        CompareOp::IsEmpty => Ok(is_empty_value(actual)),
        CompareOp::IsNotEmpty => Ok(!is_empty_value(actual)),
        _ => {
            let Some(actual) = actual else {
                return Ok(false);
            };
            match op {
                CompareOp::Eq => Ok(values_equal(actual, expected)),
                CompareOp::Ne => Ok(!values_equal(actual, expected)),
                CompareOp::Lt | CompareOp::Lte | CompareOp::Gt | CompareOp::Gte => {
                    let left = actual
                        .as_f64()
                        .ok_or_else(|| "numeric comparison requires a number".to_string())?;
                    let right = expected
                        .as_f64()
                        .ok_or_else(|| "numeric comparison requires a numeric bound".to_string())?;
                    Ok(match op {
                        CompareOp::Lt => left < right,
                        CompareOp::Lte => left <= right,
                        CompareOp::Gt => left > right,
                        CompareOp::Gte => left >= right,
                        _ => false,
                    })
                }
                CompareOp::Matches => {
                    let text = actual
                        .as_str()
                        .ok_or_else(|| "matches requires a string parameter".to_string())?;
                    let pattern = expected
                        .as_str()
                        .ok_or_else(|| "matches requires a string pattern".to_string())?;
                    let regex = Regex::new(pattern)
                        .map_err(|_| format!("invalid regular expression `{pattern}`"))?;
                    Ok(regex.is_match(text))
                }
                CompareOp::In => {
                    let list = expected
                        .as_array()
                        .ok_or_else(|| "in requires an array value".to_string())?;
                    Ok(list.iter().any(|item| values_equal(actual, item)))
                }
                CompareOp::IsEmpty | CompareOp::IsNotEmpty => unreachable!(),
            }
        }
    }
}

fn values_equal(left: &Value, right: &Value) -> bool {
    if left == right {
        return true;
    }
    match (left.as_f64(), right.as_f64()) {
        (Some(a), Some(b)) => a == b,
        _ => false,
    }
}

fn is_empty_value(value: Option<&Value>) -> bool {
    match value {
        None | Some(Value::Null) => true,
        Some(Value::String(text)) => text.is_empty(),
        Some(Value::Array(items)) => items.is_empty(),
        Some(Value::Object(map)) => map.is_empty(),
        Some(_) => false,
    }
}

fn default_failure(custom: &str, fallback: &str) -> String {
    if custom.trim().is_empty() {
        fallback.to_string()
    } else {
        custom.to_string()
    }
}

fn json_type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn collect_duplicate_ids<'a>(
    ids: impl Iterator<Item = &'a str>,
    path: &str,
    issues: &mut Vec<SchemaIssue>,
) {
    let mut seen = HashSet::new();
    for id in ids {
        if !seen.insert(id) {
            issues.push(SchemaIssue::new(
                path,
                "duplicate_id",
                format!("duplicate id `{id}`"),
            ));
        }
    }
}

/// Convenience for tests and pack authors that build a parameter criterion.
pub fn param_criterion(
    param: &str,
    op: CompareOp,
    value: Value,
    failure_message: &str,
) -> SubmissionCriterion {
    SubmissionCriterion::Param {
        param: param.into(),
        op,
        value,
        failure_message: failure_message.into(),
    }
}

/// Attach a value type id to an action parameter.
pub fn with_param_value_type(mut param: ActionParam, value_type: &str) -> ActionParam {
    param.value_type = Some(value_type.into());
    param
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::knowledge_graph::ontology_layer::{
        ev_repair_ontology, ActionParam, ActionType, Cardinality, LinkType, ObjectKind, ObjectType,
        OntologyDefinition, PropertySpec, PropertyType,
    };
    use serde_json::json;

    fn empty_def() -> OntologyDefinition {
        OntologyDefinition {
            domain: "fixture".into(),
            guardrails: Default::default(),
            object_types: vec![],
            link_types: vec![],
            action_types: vec![],
            functions: vec![],
            value_types: vec![],
            shared_properties: vec![],
            interfaces: vec![],
            structs: vec![],
        }
    }

    fn sample_object(id: &str, properties: Vec<PropertySpec>) -> ObjectType {
        let pk = properties
            .first()
            .map(|p| p.name.clone())
            .unwrap_or_else(|| "id".into());
        ObjectType {
            id: id.into(),
            iri: format!("https://example.test/{id}"),
            label: id.into(),
            description: "fixture".into(),
            icon: "Box".into(),
            color: "slate".into(),
            primary_key: pk.clone(),
            title_property: pk,
            kind: ObjectKind::Knowledge,
            properties,
            implements: vec![],
            shared_properties: vec![],
            permissions: Default::default(),
        }
    }

    #[test]
    fn seed_ontology_passes_schema_validation() {
        let report = validate_ontology(&ev_repair_ontology());
        assert!(
            report.valid,
            "seed ontology should be valid:\n{}",
            report.error_message()
        );
    }

    #[test]
    fn legacy_ontology_json_without_new_collections_still_deserializes() {
        let json = r#"{
            "domain": "legacy",
            "object_types": [],
            "link_types": [],
            "action_types": [],
            "functions": []
        }"#;
        let def = parse_and_validate_ontology(json).expect("legacy document");
        assert!(def.value_types.is_empty());
        assert!(def.interfaces.is_empty());
        assert!(def.shared_properties.is_empty());
        assert!(def.structs.is_empty());
    }

    #[test]
    fn unknown_value_type_reference_is_actionable() {
        let mut def = empty_def();
        def.object_types.push(sample_object(
            "Battery",
            vec![
                PropertySpec {
                    name: "id".into(),
                    label: "id".into(),
                    prop_type: PropertyType::String,
                    required: true,
                    description: None,
                    enum_values: vec![],
                    value_type: None,
                    shared_property: None,
                    struct_type: None,
                },
                PropertySpec {
                    name: "soh".into(),
                    label: "SOH".into(),
                    prop_type: PropertyType::Number,
                    required: false,
                    description: None,
                    enum_values: vec![],
                    value_type: Some("MissingPercent".into()),
                    shared_property: None,
                    struct_type: None,
                },
            ],
        ));
        let report = validate_ontology(&def);
        assert!(!report.valid);
        assert!(report.error_message().contains("MissingPercent"));
        assert!(report
            .issues
            .iter()
            .any(|issue| issue.path.contains("value_type")));
    }

    #[test]
    fn value_type_rejects_out_of_range_and_pattern_mismatch() {
        let value_type = ValueType {
            id: "SohPercent".into(),
            label: "SOH".into(),
            description: String::new(),
            base_type: PropertyType::Number,
            constraints: ValueConstraints {
                min: Some(0.0),
                max: Some(100.0),
                ..Default::default()
            },
        };
        assert!(check_value_type(&value_type, &json!(87.5)).is_ok());
        let err = check_value_type(&value_type, &json!(150)).unwrap_err();
        assert!(err.contains("above max"));

        let vin = ValueType {
            id: "Vin".into(),
            label: "VIN".into(),
            description: String::new(),
            base_type: PropertyType::String,
            constraints: ValueConstraints {
                pattern: Some("^[A-Z0-9]{3}$".into()),
                min_length: Some(3),
                max_length: Some(3),
                ..Default::default()
            },
        };
        assert!(check_value_type(&vin, &json!("A1B")).is_ok());
        assert!(check_value_type(&vin, &json!("nope")).is_err());
    }

    #[test]
    fn interface_implementation_requires_matching_properties() {
        let mut def = empty_def();
        def.interfaces.push(InterfaceType {
            id: "Diagnosable".into(),
            iri: "https://example.test/Diagnosable".into(),
            label: "Diagnosable".into(),
            description: String::new(),
            properties: vec![PropertySpec::new("code", "Code", PropertyType::String).required()],
            shared_properties: vec![],
            extends: vec![],
            links: vec![],
        });
        let mut object = sample_object(
            "FaultCode",
            vec![PropertySpec::new("code", "Code", PropertyType::String).required()],
        );
        object.implements = vec!["Diagnosable".into()];
        def.object_types.push(object);
        assert!(validate_ontology(&def).valid);

        def.object_types[0].properties.clear();
        def.object_types[0]
            .properties
            .push(PropertySpec::new("id", "id", PropertyType::String).required());
        def.object_types[0].primary_key = "id".into();
        def.object_types[0].title_property = "id".into();
        let report = validate_ontology(&def);
        assert!(!report.valid);
        assert!(report.error_message().contains("missing property `code`"));
    }

    #[test]
    fn shared_property_is_resolved_onto_object_type() {
        let mut def = empty_def();
        def.shared_properties.push(SharedProperty {
            id: "captured_at".into(),
            spec: PropertySpec::new("captured_at", "Captured at", PropertyType::DateTime),
        });
        let mut object = sample_object(
            "DataSource",
            vec![PropertySpec::new("source_id", "Source", PropertyType::String).required()],
        );
        object.shared_properties = vec!["captured_at".into()];
        def.object_types.push(object);
        assert!(validate_ontology(&def).valid);
        let resolved = resolve_object_properties(&def, &def.object_types[0]).unwrap();
        assert!(resolved
            .iter()
            .any(|property| property.name == "captured_at"));
    }

    #[test]
    fn struct_instance_requires_declared_fields() {
        let mut def = empty_def();
        def.structs.push(StructType {
            id: "CostRange".into(),
            label: "Cost range".into(),
            description: String::new(),
            fields: vec![
                PropertySpec::new("min_price", "Min", PropertyType::Number).required(),
                PropertySpec::new("max_price", "Max", PropertyType::Number).required(),
            ],
        });
        def.object_types.push(sample_object(
            "CostReference",
            vec![
                PropertySpec::new("cost_id", "Cost", PropertyType::String).required(),
                PropertySpec {
                    name: "range".into(),
                    label: "Range".into(),
                    prop_type: PropertyType::String,
                    required: true,
                    description: None,
                    enum_values: vec![],
                    value_type: None,
                    shared_property: None,
                    struct_type: Some("CostRange".into()),
                },
            ],
        ));
        assert!(validate_ontology(&def).valid);
        let mut instance = Map::new();
        instance.insert("cost_id".into(), json!("C1"));
        instance.insert("range".into(), json!({"min_price": 10.0}));
        let report = validate_object_instance(&def, "CostReference", &instance);
        assert!(!report.valid);
        assert!(report.error_message().contains("max_price"));
    }

    #[test]
    fn submission_criteria_block_invalid_action_params() {
        let mut action = ActionType {
            id: "UpdateBatterySoh".into(),
            iri: "https://example.test/action/UpdateBatterySoh".into(),
            label: "Update SOH".into(),
            description: String::new(),
            applies_to: "Battery".into(),
            parameters: vec![
                ActionParam::new("battery_id", "Battery", PropertyType::String, true),
                with_param_value_type(
                    ActionParam::new("soh", "SOH", PropertyType::Number, true),
                    "SohPercent",
                ),
            ],
            preconditions: vec![],
            side_effects: vec![],
            icon: "Zap".into(),
            guardrails: Default::default(),
            permissions: Default::default(),
            submission_criteria: vec![SubmissionCriterion::All {
                criteria: vec![
                    param_criterion("soh", CompareOp::Gte, json!(0), "SOH must be at least 0"),
                    param_criterion("soh", CompareOp::Lte, json!(100), "SOH must be at most 100"),
                ],
                failure_message: "SOH must be between 0 and 100".into(),
            }],
        };
        let mut def = empty_def();
        def.value_types.push(ValueType {
            id: "SohPercent".into(),
            label: "SOH".into(),
            description: String::new(),
            base_type: PropertyType::Number,
            constraints: ValueConstraints {
                min: Some(0.0),
                max: Some(100.0),
                ..Default::default()
            },
        });
        def.object_types.push(sample_object(
            "Battery",
            vec![PropertySpec::new("battery_id", "Battery", PropertyType::String).required()],
        ));
        def.action_types.push(action.clone());
        assert!(validate_ontology(&def).valid);

        let mut ok = Map::new();
        ok.insert("battery_id".into(), json!("BAT-1"));
        ok.insert("soh".into(), json!(87.5));
        assert!(validate_action_submission(&def, &action, &ok).valid);

        let mut bad = Map::new();
        bad.insert("battery_id".into(), json!("BAT-1"));
        bad.insert("soh".into(), json!(150));
        let report = validate_action_submission(&def, &action, &bad);
        assert!(!report.valid);
        assert!(report.error_message().contains("SOH must be"));

        action.submission_criteria = vec![param_criterion(
            "missing",
            CompareOp::IsNotEmpty,
            json!(null),
            "missing param",
        )];
        def.action_types[0] = action;
        let schema = validate_ontology(&def);
        assert!(!schema.valid);
        assert!(schema.error_message().contains("unknown parameter"));
    }

    #[test]
    fn parse_error_names_json_problem() {
        let err = parse_and_validate_ontology("{").unwrap_err();
        assert!(err.contains("could not be parsed"));
        assert!(err.contains("line"));
        assert!(err.contains("column"));
        let packed = pack_schema_error("ontology/schema.json", &err);
        assert!(packed.contains("ontology/schema.json"));
        assert!(packed.contains("Fix the named path"));
    }

    #[test]
    fn interface_implementation_requires_matching_links() {
        let mut def = empty_def();
        def.object_types.push(sample_object(
            "Vehicle",
            vec![PropertySpec::new("vin", "VIN", PropertyType::String).required()],
        ));
        def.interfaces.push(InterfaceType {
            id: "Diagnosable".into(),
            iri: "https://example.test/Diagnosable".into(),
            label: "Diagnosable".into(),
            description: String::new(),
            properties: vec![PropertySpec::new("code", "Code", PropertyType::String).required()],
            shared_properties: vec![],
            extends: vec![],
            links: vec![InterfaceLink {
                id: "diagnosesVehicle".into(),
                target: "Vehicle".into(),
                cardinality: Cardinality::ManyToOne,
            }],
        });
        let mut object = sample_object(
            "FaultCode",
            vec![PropertySpec::new("code", "Code", PropertyType::String).required()],
        );
        object.implements = vec!["Diagnosable".into()];
        def.object_types.push(object);
        let report = validate_ontology(&def);
        assert!(!report.valid);
        assert!(report
            .error_message()
            .contains("missing link `diagnosesVehicle`"));

        def.link_types.push(LinkType {
            id: "diagnosesVehicle".into(),
            iri: "https://example.test/diagnosesVehicle".into(),
            label: "diagnoses vehicle".into(),
            description: String::new(),
            source: "FaultCode".into(),
            target: "Vehicle".into(),
            cardinality: Cardinality::ManyToOne,
        });
        assert!(validate_ontology(&def).valid);
    }

    #[test]
    fn current_user_and_object_property_criteria_use_context() {
        let mut action = ActionType {
            id: "UpdateBatterySoh".into(),
            iri: "https://example.test/action/UpdateBatterySoh".into(),
            label: "Update SOH".into(),
            description: String::new(),
            applies_to: "Battery".into(),
            parameters: vec![ActionParam::new(
                "battery_id",
                "Battery",
                PropertyType::String,
                true,
            )],
            preconditions: vec![],
            side_effects: vec![],
            icon: "Zap".into(),
            guardrails: Default::default(),
            permissions: Default::default(),
            submission_criteria: vec![
                SubmissionCriterion::CurrentUser {
                    field: UserField::Role,
                    op: CompareOp::In,
                    value: json!(["technician"]),
                    failure_message: "technician role required".into(),
                },
                SubmissionCriterion::ObjectProperty {
                    property: "soh".into(),
                    op: CompareOp::Lte,
                    value: json!(100),
                    failure_message: "current SOH must be readable".into(),
                },
            ],
        };
        let mut def = empty_def();
        def.object_types.push(sample_object(
            "Battery",
            vec![
                PropertySpec::new("battery_id", "Battery", PropertyType::String).required(),
                PropertySpec::new("soh", "SOH", PropertyType::Number),
            ],
        ));
        def.action_types.push(action.clone());
        assert!(validate_ontology(&def).valid);
        assert!(criteria_need_object_properties(&action));

        let mut params = Map::new();
        params.insert("battery_id".into(), json!("BAT-1"));
        let mut denied_context =
            SubmissionContext::from_claims_and_roles("actor", "tenant", "project", vec![]);
        denied_context
            .object_properties
            .insert("soh".into(), json!(87.5));
        let denied =
            validate_action_submission_with_context(&def, &action, &params, &denied_context);
        assert!(!denied.valid);
        assert!(denied.error_message().contains("technician role required"));

        let mut context = SubmissionContext::from_claims_and_roles(
            "actor",
            "tenant",
            "project",
            vec!["technician".into()],
        );
        context.object_properties.insert("soh".into(), json!(87.5));
        assert!(validate_action_submission_with_context(&def, &action, &params, &context).valid);

        action.submission_criteria = vec![SubmissionCriterion::ObjectProperty {
            property: "soh".into(),
            op: CompareOp::Lte,
            value: json!(100),
            failure_message: String::new(),
        }];
        let missing = validate_action_submission(&def, &action, &params);
        assert!(!missing.valid);
        assert!(missing.error_message().contains("unavailable"));

        action.submission_criteria = vec![SubmissionCriterion::Not {
            criterion: Box::new(SubmissionCriterion::ObjectProperty {
                property: "soh".into(),
                op: CompareOp::Lte,
                value: json!(100),
                failure_message: String::new(),
            }),
            failure_message: "negated missing instance must not pass".into(),
        }];
        let negated = validate_action_submission(&def, &action, &params);
        assert!(
            !negated.valid,
            "unavailable object properties must fail closed even under Not"
        );
        assert!(negated.error_message().contains("unavailable"));
    }

    #[test]
    fn type_permissions_gate_edit_when_configured() {
        let open = TypePermissions::default();
        assert!(open.allows_edit(&[], "platform_admin"));
        let gated = TypePermissions {
            view_roles: vec!["reader".into()],
            edit_roles: vec!["editor".into()],
        };
        assert!(!gated.allows_edit(&[], "platform_admin"));
        assert!(gated.allows_edit(&["editor".into()], "platform_admin"));
        assert!(gated.allows_edit(&["platform_admin".into()], "platform_admin"));
        assert!(!gated.allows_view(&["editor".into()], "platform_admin"));
        assert!(gated.allows_view(&["reader".into()], "platform_admin"));
    }

    #[test]
    fn link_to_unknown_endpoint_is_rejected() {
        let mut def = empty_def();
        def.object_types.push(sample_object(
            "Brand",
            vec![PropertySpec::new("name", "Name", PropertyType::String).required()],
        ));
        def.link_types.push(LinkType {
            id: "hasModel".into(),
            iri: "https://example.test/hasModel".into(),
            label: "has model".into(),
            description: String::new(),
            source: "Brand".into(),
            target: "VehicleModel".into(),
            cardinality: Cardinality::OneToMany,
        });
        let report = validate_ontology(&def);
        assert!(!report.valid);
        assert!(report.error_message().contains("VehicleModel"));
    }

    fn diagnosable_fixture() -> (OntologyDefinition, ActionType) {
        let mut def = empty_def();
        def.interfaces.push(InterfaceType {
            id: "Diagnosable".into(),
            iri: "https://example.test/Diagnosable".into(),
            label: "Diagnosable".into(),
            description: String::new(),
            properties: vec![
                PropertySpec::new("code", "Code", PropertyType::String).required(),
                PropertySpec::new("title", "Title", PropertyType::String).required(),
            ],
            shared_properties: vec![],
            extends: vec![],
            links: vec![],
        });
        let mut fault = sample_object(
            "FaultCode",
            vec![
                PropertySpec::new("code", "Code", PropertyType::String).required(),
                PropertySpec::new("title", "Title", PropertyType::String).required(),
            ],
        );
        fault.implements = vec!["Diagnosable".into()];
        def.object_types.push(fault);
        def.object_types.push(sample_object(
            "Vehicle",
            vec![PropertySpec::new("vin", "VIN", PropertyType::String).required()],
        ));
        let action = ActionType {
            id: "TagDiagnosable".into(),
            iri: "https://example.test/action/TagDiagnosable".into(),
            label: "Tag diagnosable".into(),
            description: String::new(),
            applies_to: "Diagnosable".into(),
            parameters: vec![],
            preconditions: vec![],
            side_effects: vec![],
            icon: "Zap".into(),
            guardrails: Default::default(),
            permissions: Default::default(),
            submission_criteria: vec![SubmissionCriterion::ObjectProperty {
                property: "code".into(),
                op: CompareOp::IsNotEmpty,
                value: json!(null),
                failure_message: "diagnosable code required".into(),
            }],
        };
        def.action_types.push(action.clone());
        (def, action)
    }

    #[test]
    fn interface_targeted_action_resolves_implementer() {
        let (def, action) = diagnosable_fixture();
        assert!(validate_ontology(&def).valid);

        let implementers = object_types_implementing(&def, "Diagnosable");
        assert_eq!(
            implementers
                .iter()
                .map(|item| item.id.as_str())
                .collect::<Vec<_>>(),
            vec!["FaultCode"]
        );

        let resolved = resolve_action_object_type(&def, &action, Some("FaultCode")).unwrap();
        assert_eq!(resolved.id, "FaultCode");

        let missing = resolve_action_object_type(&def, &action, None).unwrap_err();
        assert_eq!(missing.code, "interface_target_required");
        assert!(missing.message.contains("object_type"));

        let wrong = resolve_action_object_type(&def, &action, Some("Vehicle")).unwrap_err();
        assert_eq!(wrong.code, "interface_not_implemented");
        assert!(wrong.message.contains("Vehicle"));
    }

    #[test]
    fn interface_action_rejects_unknown_object_property() {
        let (mut def, mut action) = diagnosable_fixture();
        action.submission_criteria = vec![SubmissionCriterion::ObjectProperty {
            property: "vin".into(),
            op: CompareOp::IsNotEmpty,
            value: json!(null),
            failure_message: String::new(),
        }];
        def.action_types[0] = action;
        let report = validate_ontology(&def);
        assert!(!report.valid);
        assert!(report.error_message().contains("vin"));
    }
}
