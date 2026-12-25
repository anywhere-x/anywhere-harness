use super::*;
use crate::store::{
    PreparedUserMessage, ProductSource,
    admission::{
        AdmitMessage, PendingMessage,
        replay::{ConfigFact, verify_consumed},
    },
};
use serde_json::value::RawValue;
use serde_json::{Map, json};

fn object(value: Value) -> Map<String, Value> {
    value.as_object().cloned().expect("fixture is an object")
}

fn patch(value: Value) -> Map<String, Value> {
    object(value)
}

/// A baseline with every kind of old value at every depth.
fn baseline() -> Map<String, Value> {
    object(json!({
        "agent": {
            "name": "assistant", "label": "旧名", "system_prompt": "用中文回答",
            "model_policy": {"model_id": "deep", "thinking_level": "high"},
            "context": {"trigger_ratio": 0.8, "reserve_ratio": 0.1},
            "budget": {"max_steps": 40, "max_wall_s": null},
            "tools": ["Read", "Grep"]
        },
        "models": [{"id": "deep"}, {"id": "fast"}],
        "max_running_subagents": 4,
        "permission": {"preset": "readonly", "name": "文本问答"},
        "workspaces": {"list": [{"id": "w", "path": "/w"}], "active": "w"}
    }))
}

fn sealed(ct: &str) -> Value {
    json!({"$secret": {"kid": "fixture", "nonce": "AAAAAAAAAAAAAAAA", "ct": ct}})
}

fn composed(baseline: Value, patch_value: Value) -> Result<Map<String, Value>, ApplyError> {
    apply(&object(baseline), &patch(patch_value))
}

fn refused(baseline: Value, patch_value: Value) -> ApplyError {
    composed(baseline, patch_value).expect_err("the patch must be refused")
}

fn entry_refused(patch_value: Value) -> EntryError {
    validate_entry(&patch(patch_value)).expect_err("the patch must be refused at entry")
}

// ---------------------------------------------------------------------------
// Recursive merge, replacement, null (R1, R2, R3)
// ---------------------------------------------------------------------------

// @proves execution-config "两个值都是对象时逐字段递归合并，省略的字段沿用旧值"
#[test]
fn objects_merge_field_by_field_at_every_depth() {
    let candidate = composed(
        json!({"a": {"b": {"c": 1, "d": 2}, "e": 3}, "f": 4}),
        json!({"a": {"b": {"c": 9}}}),
    )
    .unwrap();
    assert_eq!(
        Value::Object(candidate),
        json!({"a": {"b": {"c": 9, "d": 2}, "e": 3}, "f": 4})
    );
}

#[test]
fn a_nested_patch_keeps_every_omitted_sibling() {
    let candidate = composed(
        json!(baseline()),
        json!({"agent": {"model_policy": {"thinking_level": "medium"}}}),
    )
    .unwrap();
    let expected = json!({
        "agent": {
            "name": "assistant", "label": "旧名", "system_prompt": "用中文回答",
            "model_policy": {"model_id": "deep", "thinking_level": "medium"},
            "context": {"trigger_ratio": 0.8, "reserve_ratio": 0.1},
            "budget": {"max_steps": 40, "max_wall_s": null},
            "tools": ["Read", "Grep"]
        },
        "models": [{"id": "deep"}, {"id": "fast"}],
        "max_running_subagents": 4,
        "permission": {"preset": "readonly", "name": "文本问答"},
        "workspaces": {"list": [{"id": "w", "path": "/w"}], "active": "w"}
    });
    assert_eq!(Value::Object(candidate), expected);
}

// @proves execution-config "写入的新值是数组、标量或 null 时整体替换旧值"
#[test]
fn arrays_scalars_and_null_replace_the_old_value_whole() {
    let base = json!({"tools": ["Read", "Grep"], "label": "旧名", "steps": 40, "gone": "x"});
    let candidate = composed(
        base.clone(),
        json!({"tools": ["Bash"], "label": "新名", "steps": null, "gone": null}),
    )
    .unwrap();
    assert_eq!(
        Value::Object(candidate),
        json!({"tools": ["Bash"], "label": "新名", "steps": null, "gone": null})
    );
}

// @proves execution-config "`null` 作为值写入，是否允许由字段契约决定" — a null member stays a member
#[test]
fn null_is_a_value_and_stays_present_after_composition() {
    let candidate = composed(json!({"label": "旧名"}), json!({"label": null})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"label": null}));
    // A null written where nothing existed declares a null member.
    let candidate = composed(json!({}), json!({"label": null})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"label": null}));
    // A null member is kept by a merge of its parent.
    let candidate = composed(
        json!({"agent": {"label": null, "name": "a"}}),
        json!({"agent": {"name": "b"}}),
    )
    .unwrap();
    assert_eq!(
        Value::Object(candidate),
        json!({"agent": {"label": null, "name": "b"}})
    );
}

// @proves execution-config "旧值不存在或类型不同时采用新值"
#[test]
fn a_missing_or_differently_typed_old_value_takes_the_new_one() {
    let cases: Vec<(Value, Value, Value)> = vec![
        (json!({}), json!({"x": {"a": 1}}), json!({"x": {"a": 1}})),
        (
            json!({"x": [1]}),
            json!({"x": {"a": 1}}),
            json!({"x": {"a": 1}}),
        ),
        (json!({"x": {"a": 1}}), json!({"x": [1]}), json!({"x": [1]})),
        (
            json!({"x": "s"}),
            json!({"x": {"a": 1}}),
            json!({"x": {"a": 1}}),
        ),
        (json!({"x": {"a": 1}}), json!({"x": "s"}), json!({"x": "s"})),
        (
            json!({"x": null}),
            json!({"x": {"a": 1}}),
            json!({"x": {"a": 1}}),
        ),
        (
            json!({"x": {"a": 1}}),
            json!({"x": null}),
            json!({"x": null}),
        ),
        (
            json!({"x": {"a": {"b": 1}}}),
            json!({"x": {"a": [1, 2]}}),
            json!({"x": {"a": [1, 2]}}),
        ),
    ];
    assert_eq!(cases.len(), 8);
    for (base, patch_value, expected) in cases {
        assert_eq!(
            Value::Object(composed(base.clone(), patch_value.clone()).unwrap()),
            expected,
            "{base:?}"
        );
    }
}

// An empty object merges nothing: it is neither a replacement nor a write.
#[test]
fn an_empty_object_changes_nothing_by_itself() {
    let candidate = composed(json!({"x": {"a": 1}}), json!({"x": {}})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"x": {"a": 1}}));
    // Where nothing existed, the empty object is declared as-is (R3).
    let candidate = composed(json!({}), json!({"x": {}})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"x": {}}));
    // An empty object over a scalar replaces it (type differs).
    let candidate = composed(json!({"x": "s"}), json!({"x": {}})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"x": {}}));
}

// @proves execution-config "旧值不存在或类型不同时采用新值" — at a nested
// level, where the parent exists but the member does not yet: the new
// member is added under the kept parent.
#[test]
fn a_nested_member_absent_from_the_baseline_is_added_under_its_kept_parent() {
    let candidate = composed(
        json!(baseline()),
        json!({"agent": {"description": "新描述", "budget": {"max_wall_s": 30}}}),
    )
    .unwrap();
    assert_eq!(candidate["agent"]["description"], "新描述");
    assert_eq!(candidate["agent"]["name"], "assistant");
    assert_eq!(
        candidate["agent"]["budget"],
        json!({"max_steps": 40, "max_wall_s": 30})
    );
    // A whole branch absent from the baseline is declared as written.
    let base = json!({"agent": {"name": "a"}});
    let candidate = composed(base, json!({"agent": {"context": {"trigger_ratio": 0.5}}})).unwrap();
    assert_eq!(
        Value::Object(candidate),
        json!({"agent": {"name": "a", "context": {"trigger_ratio": 0.5}}})
    );
    // A member removed earlier can be written back by a later patch.
    let after_removal = composed(json!(baseline()), json!({"remove": ["/agent/label"]})).unwrap();
    let candidate = composed(
        Value::Object(after_removal),
        json!({"agent": {"label": "新名"}}),
    )
    .unwrap();
    assert_eq!(candidate["agent"]["label"], "新名");
}

// The baseline is never modified.
#[test]
fn apply_leaves_the_baseline_untouched() {
    let base = baseline();
    let before = Value::Object(base.clone());
    composed(
        before.clone(),
        json!({"agent": {"label": "新名"}, "remove": ["/agent/tools"]}),
    )
    .unwrap();
    assert_eq!(Value::Object(base), before);
}

// ---------------------------------------------------------------------------
// Removals: only object members, only the named member, absent is a no-op (R5, R6, R7)
// ---------------------------------------------------------------------------

// @proves execution-config "删除只作用于所列成员，父对象仍存在"
#[test]
fn a_removal_deletes_only_the_named_member_and_keeps_the_parent() {
    let candidate = composed(json!(baseline()), json!({"remove": ["/agent/label"]})).unwrap();
    assert_eq!(candidate["agent"]["label"], Value::Null);
    assert!(
        candidate["agent"]
            .as_object()
            .unwrap()
            .get("label")
            .is_none()
    );
    assert_eq!(candidate["agent"]["name"], "assistant");
    assert_eq!(
        candidate["agent"]["context"],
        json!({"trigger_ratio": 0.8, "reserve_ratio": 0.1})
    );
}

// @proves execution-config "路径只经过对象，删除数组时指向整个数组"
#[test]
fn removing_an_array_removes_the_whole_array_at_its_property() {
    let candidate = composed(
        json!(baseline()),
        json!({"remove": ["/agent/tools", "/models"]}),
    )
    .unwrap();
    assert!(
        candidate["agent"]
            .as_object()
            .unwrap()
            .get("tools")
            .is_none()
    );
    assert!(candidate.get("models").is_none());
    assert_eq!(candidate["agent"]["budget"]["max_steps"], 40);
}

// Removing an object removes it whole, not its members one by one.
#[test]
fn removing_an_object_removes_it_whole() {
    let candidate = composed(json!(baseline()), json!({"remove": ["/agent/context"]})).unwrap();
    assert!(
        candidate["agent"]
            .as_object()
            .unwrap()
            .get("context")
            .is_none()
    );
    assert_eq!(
        candidate["agent"]["budget"],
        json!({"max_steps": 40, "max_wall_s": null})
    );
}

// @proves decisions.md "合法的删除路径找不到成员时视为空操作"
#[test]
fn an_absent_member_is_a_no_op_at_every_depth() {
    let base = baseline();
    for path in [
        "/agent/description",
        "/agent/model_policy/absent",
        "/absent",
        "/absent/deeper/still_absent",
        "/permission/attitude",
        "/",
    ] {
        let candidate = composed(json!(base.clone()), json!({"remove": [path]})).unwrap();
        assert_eq!(
            Value::Object(candidate),
            Value::Object(base.clone()),
            "{path}"
        );
    }
}

// A removal that follows a write is applied to the composed candidate: the
// path is judged on the result, not on the superseded baseline shape.
#[test]
fn removals_are_applied_after_the_writes() {
    // Baseline `a` is a scalar; the write makes it an object; the removal
    // targets a sibling of the written leaf and finds nothing to delete.
    let candidate = composed(json!({"a": 1}), json!({"a": {"b": 2}, "remove": ["/a/c"]})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"a": {"b": 2}}));
    // Same with an array replaced by an object.
    let candidate = composed(
        json!({"a": [1]}),
        json!({"a": {"b": 2}, "remove": ["/a/c"]}),
    )
    .unwrap();
    assert_eq!(Value::Object(candidate), json!({"a": {"b": 2}}));
    // The written leaf itself is never a removal target (entry refuses that).
}

// ---------------------------------------------------------------------------
// Removal paths that cross an existing array or scalar (baseline dependent)
// ---------------------------------------------------------------------------

// @proves execution-config "路径只经过对象" — crossing an existing array or
// scalar is an illegal application, judged at intake on the baseline.
#[test]
fn a_path_crossing_an_existing_array_or_scalar_is_refused_at_intake() {
    for path in [
        "/models/0",
        "/models/0/id",
        "/agent/tools/0",
        "/agent/name/first",
        "/max_running_subagents/x",
        "/agent/budget/max_steps/x",
    ] {
        assert_eq!(
            refused(json!(baseline()), json!({"remove": [path]})),
            ApplyError::ThroughNonObject { index: 0 },
            "{path}"
        );
    }
}

// A null member exists and is not an object: crossing it is refused, while
// removing the null member itself is a plain removal.
#[test]
fn a_null_member_is_crossed_with_a_refusal_and_removed_as_a_member() {
    assert_eq!(
        refused(
            json!(baseline()),
            json!({"remove": ["/agent/budget/max_wall_s/x"]})
        ),
        ApplyError::ThroughNonObject { index: 0 }
    );
    let candidate = composed(
        json!(baseline()),
        json!({"remove": ["/agent/budget/max_wall_s"]}),
    )
    .unwrap();
    assert!(
        candidate["agent"]["budget"]
            .as_object()
            .unwrap()
            .get("max_wall_s")
            .is_none()
    );
}

// The refusal names the offending item by index, whatever else is listed.
#[test]
fn the_intake_refusal_names_the_offending_item() {
    assert_eq!(
        refused(
            json!(baseline()),
            json!({"remove": ["/agent/label", "/absent", "/models/0/id"]})
        ),
        ApplyError::ThroughNonObject { index: 2 }
    );
    // Nothing was applied: the candidate is refused whole, not partially.
}

// ---------------------------------------------------------------------------
// JSON Pointer syntax (R4, R11)
// ---------------------------------------------------------------------------

// @proves execution-config "成员名中的 / 写成 ~1，~ 写成 ~0"
#[test]
fn pointer_tokens_are_unescaped_in_the_right_order() {
    let base = json!({"a/b": {"c": 1}, "a~b": 2, "m~n": {"x": 1}});
    let candidate = composed(base.clone(), json!({"remove": ["/a~1b", "/a~0b"]})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"m~n": {"x": 1}}));
    // `~01` is the literal name `~1`, not `/`: `~1` is undone before `~0`.
    let base = json!({"x": {"~1": 1, "/": 2}});
    let candidate = composed(base.clone(), json!({"remove": ["/x/~01"]})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"x": {"/": 2}}));
    // An empty name is a name: `/` removes the root member `""`, leaving the
    // rest of the root in place.
    let base = json!({"": {"": 1, "a": 2}, "b": 3});
    let candidate = composed(base, json!({"remove": ["/"]})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"b": 3}));
    // `//` removes the empty-named member inside `""`.
    let base = json!({"": {"": 1, "a": 2}, "b": 3});
    let candidate = composed(base, json!({"remove": ["//"]})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"": {"a": 2}, "b": 3}));
}

#[test]
fn malformed_pointers_are_refused_at_entry() {
    for bad in ["", "agent", "/agent/~2x", "/a/~", "~0agent", "/a~"] {
        assert_eq!(
            entry_refused(json!({"remove": [bad]})),
            EntryError::MalformedPointer { index: 0 },
            "{bad:?}"
        );
    }
    // The index is the item's position in `remove`.
    assert_eq!(
        entry_refused(json!({"remove": ["/agent/label", "/ok", "nope"]})),
        EntryError::MalformedPointer { index: 2 }
    );
    // A non-string item is not a pointer.
    assert_eq!(
        entry_refused(json!({"remove": [7]})),
        EntryError::MalformedPointer { index: 0 }
    );
}

#[test]
fn a_remove_that_is_not_an_array_is_refused_at_entry() {
    assert_eq!(
        entry_refused(json!({"remove": "/agent"})),
        EntryError::MalformedRemove
    );
    assert_eq!(
        entry_refused(json!({"remove": {"a": 1}})),
        EntryError::MalformedRemove
    );
    assert_eq!(
        entry_refused(json!({"remove": null})),
        EntryError::MalformedRemove
    );
}

// ---------------------------------------------------------------------------
// Entry: at least one item (R12)
// ---------------------------------------------------------------------------

// @proves execution-config "config_patch 至少带一项"
#[test]
fn a_patch_with_no_field_and_no_removal_is_refused() {
    assert_eq!(entry_refused(json!({})), EntryError::Empty);
    assert_eq!(entry_refused(json!({"remove": []})), EntryError::Empty);
    // A written field satisfies the rule on its own; so does a removal.
    assert_eq!(
        validate_entry(&patch(json!({"max_running_subagents": null}))),
        Ok(())
    );
    assert_eq!(
        validate_entry(&patch(json!({"remove": ["/agent/label"]}))),
        Ok(())
    );
}

// ---------------------------------------------------------------------------
// Entry: the protected /permission (R10)
// ---------------------------------------------------------------------------

// @proves execution-config "入口拒绝删除整个 /permission"
#[test]
fn removing_the_whole_permission_is_refused_at_entry() {
    assert_eq!(
        entry_refused(json!({"remove": ["/permission"]})),
        EntryError::PermissionRemoval { index: 0 }
    );
    assert_eq!(
        entry_refused(json!({"remove": ["/agent/label", "/permission"]})),
        EntryError::PermissionRemoval { index: 1 }
    );
    // A patch that would leave the session without a permission declaration
    // by other means is not this rule's business: the composed candidate is
    // validated elsewhere.
}

// Members *inside* /permission, and names that merely look like it, are
// ordinary removals.
#[test]
fn permission_members_and_look_alike_names_are_removable() {
    assert_eq!(
        validate_entry(&patch(json!({"remove": ["/permission/name"]}))),
        Ok(())
    );
    assert_eq!(
        validate_entry(&patch(json!({"remove": ["/permissions"]}))),
        Ok(())
    );
    // `/permission/` names the empty-named member inside `permission`.
    assert_eq!(
        validate_entry(&patch(json!({"remove": ["/permission/"]}))),
        Ok(())
    );
    let candidate = composed(json!(baseline()), json!({"remove": ["/permission/name"]})).unwrap();
    assert_eq!(candidate["permission"], json!({"preset": "readonly"}));
}

// ---------------------------------------------------------------------------
// Entry: duplicate and overlapping removals (R8)
// ---------------------------------------------------------------------------

// @proves execution-config "引擎拒绝重复删除、同时删除父子路径"
#[test]
fn duplicate_removals_are_refused() {
    assert_eq!(
        entry_refused(json!({"remove": ["/agent/label", "/agent/name", "/agent/label"]})),
        EntryError::DuplicateRemoval { index: 2, other: 0 }
    );
    // The same member spelled the same way twice, with an escape in it.
    assert_eq!(
        entry_refused(json!({"remove": ["/a~1b", "/a~1b"]})),
        EntryError::DuplicateRemoval { index: 1, other: 0 }
    );
    assert_eq!(
        entry_refused(json!({"remove": ["/a~1b/c", "/a~1b/c"]})),
        EntryError::DuplicateRemoval { index: 1, other: 0 }
    );
}

// `/a~1b` is the one member `a/b`; `/a/b` is `b` inside `a`. They share no
// ancestor beyond the root, so both may be removed in one request.
#[test]
fn an_escaped_slash_name_and_a_nested_path_are_different_members() {
    let cfg = json!({"remove": ["/a~1b", "/a/b"]});
    assert_eq!(validate_entry(&patch(cfg.clone())), Ok(()));
    let candidate = composed(json!({"a/b": 1, "a": {"b": 2, "c": 3}}), cfg).unwrap();
    assert_eq!(Value::Object(candidate), json!({"a": {"c": 3}}));
}

// The escape itself does not make two pointers the same member: `~01` is the
// literal name `~1`, which is not `/`.
#[test]
fn escapes_are_compared_by_the_decoded_name() {
    let cfg = json!({"remove": ["/x/~01", "/x/~1"]});
    assert_eq!(validate_entry(&patch(cfg.clone())), Ok(()));
    let candidate = composed(json!({"x": {"~1": 1, "/": 2, "y": 3}}), cfg).unwrap();
    assert_eq!(Value::Object(candidate), json!({"x": {"y": 3}}));
}

#[test]
fn parent_and_child_removals_are_refused_in_either_order() {
    assert_eq!(
        entry_refused(json!({"remove": ["/agent", "/agent/label"]})),
        EntryError::OverlappingRemoval { index: 1, other: 0 }
    );
    assert_eq!(
        entry_refused(json!({"remove": ["/agent/label", "/agent"]})),
        EntryError::OverlappingRemoval { index: 1, other: 0 }
    );
    assert_eq!(
        entry_refused(
            json!({"remove": ["/agent/label", "/agent/name", "/agent/model_policy/thinking_level", "/agent/model_policy"]})
        ),
        EntryError::OverlappingRemoval { index: 3, other: 2 }
    );
}

// Siblings and cousins under a shared ancestor are independent removals.
#[test]
fn unrelated_removals_under_a_shared_ancestor_are_accepted() {
    assert_eq!(
        validate_entry(&patch(
            json!({"remove": ["/agent/label", "/agent/name", "/permission/name", "/workspaces/active"]})
        )),
        Ok(())
    );
    let candidate = composed(
        json!(baseline()),
        json!({"remove": ["/agent/label", "/agent/name"]}),
    )
    .unwrap();
    let agent = candidate["agent"].as_object().unwrap();
    assert!(agent.get("label").is_none() && agent.get("name").is_none());
    assert_eq!(agent["system_prompt"], "用中文回答");
}

// ---------------------------------------------------------------------------
// Entry: write/remove overlap (R8, R9)
// ---------------------------------------------------------------------------

// @proves execution-config "写入和删除命中同一成员或相互覆盖"
#[test]
fn writing_and_removing_the_same_member_is_refused() {
    assert_eq!(
        entry_refused(
            json!({"agent": {"model_policy": {"thinking_level": "high"}}, "remove": ["/agent/model_policy/thinking_level"]})
        ),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent/model_policy/thinking_level".into()
        }
    );
    // The written member is an array or scalar at the top level.
    assert_eq!(
        entry_refused(json!({"models": [], "remove": ["/models"]})),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/models".into()
        }
    );
    // A null write is still a write of that member.
    assert_eq!(
        entry_refused(json!({"agent": {"label": null}, "remove": ["/agent/label"]})),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent/label".into()
        }
    );
}

// The removal covers the write (removing the ancestor of a written leaf).
#[test]
fn removing_an_ancestor_of_a_written_member_is_refused() {
    assert_eq!(
        entry_refused(
            json!({"agent": {"model_policy": {"model_id": "fast"}}, "remove": ["/agent"]})
        ),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent/model_policy/model_id".into()
        }
    );
    assert_eq!(
        entry_refused(
            json!({"agent": {"model_policy": {"model_id": "fast"}}, "remove": ["/agent/model_policy"]})
        ),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent/model_policy/model_id".into()
        }
    );
    // Several removals: the first that overlaps is reported.
    assert_eq!(
        entry_refused(json!({"agent": {"label": "x"}, "remove": ["/permission/name", "/agent"]})),
        EntryError::WriteRemoveOverlap {
            index: 1,
            write: "/agent/label".into()
        }
    );
}

// The write covers the removal (a scalar or array written where the removal
// descends).
#[test]
fn writing_an_ancestor_of_a_removed_member_is_refused() {
    assert_eq!(
        entry_refused(json!({"agent": ["not", "an", "object"], "remove": ["/agent/label"]})),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent".into()
        }
    );
    assert_eq!(
        entry_refused(json!({"agent": {"tools": []}, "remove": ["/agent/tools/0"]})),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent/tools".into()
        }
    );
}

// @proves execution-config "对象作为合并容器时，允许写一个子字段并删除另一个子字段"
#[test]
fn writing_one_child_and_removing_another_under_the_same_container_is_accepted() {
    let cfg = json!({
        "agent": {"context": {"trigger_ratio": 0.7}},
        "remove": ["/agent/label"]
    });
    assert_eq!(validate_entry(&patch(cfg.clone())), Ok(()));
    let candidate = composed(json!(baseline()), cfg).unwrap();
    assert!(
        candidate["agent"]
            .as_object()
            .unwrap()
            .get("label")
            .is_none()
    );
    assert_eq!(
        candidate["agent"]["context"],
        json!({"trigger_ratio": 0.7, "reserve_ratio": 0.1})
    );

    // The documented model switch: write model_id, remove thinking_level.
    let cfg = json!({
        "agent": {"model_policy": {"model_id": "fast"}},
        "remove": ["/agent/model_policy/thinking_level"]
    });
    assert_eq!(validate_entry(&patch(cfg.clone())), Ok(()));
    let candidate = composed(json!(baseline()), cfg).unwrap();
    assert_eq!(
        candidate["agent"]["model_policy"],
        json!({"model_id": "fast"})
    );
}

// A write at a deep leaf and a removal of an unrelated top-level member.
#[test]
fn writes_and_removals_in_different_branches_are_accepted() {
    let cfg = json!({"agent": {"context": {"trigger_ratio": 0.7}}, "remove": ["/workspaces/active", "/models"]});
    assert_eq!(validate_entry(&patch(cfg.clone())), Ok(()));
    let candidate = composed(json!(baseline()), cfg).unwrap();
    assert!(candidate.get("models").is_none());
    assert!(
        candidate["workspaces"]
            .as_object()
            .unwrap()
            .get("active")
            .is_none()
    );
    assert_eq!(candidate["agent"]["context"]["trigger_ratio"], 0.7);
}

// A written member name containing `/` or `~` is reported escaped, and
// compared by its unescaped name.
#[test]
fn written_member_names_are_compared_unescaped_and_reported_escaped() {
    let cfg = json!({"agent": {"a/b": 1}, "remove": ["/agent/a~1b"]});
    assert_eq!(
        entry_refused(cfg),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/agent/a~1b".into()
        }
    );
    // `/agent/a/b` is a different member: no overlap.
    assert_eq!(
        validate_entry(&patch(
            json!({"agent": {"a/b": 1}, "remove": ["/agent/a/b"]})
        )),
        Ok(())
    );
}

// An empty object writes nothing, so it neither overlaps nor protects a
// removal. Recorded here so the behaviour is visible; see the checkpoint
// for the pending ruling on whether an empty object should count as a write.
#[test]
fn an_empty_object_is_not_a_written_member_for_overlap_purposes() {
    assert_eq!(
        validate_entry(&patch(json!({"agent": {}, "remove": ["/agent"]}))),
        Ok(())
    );
    let candidate = composed(
        json!(baseline()),
        json!({"agent": {}, "remove": ["/agent"]}),
    )
    .unwrap();
    assert!(candidate.get("agent").is_none());
    // Nested empty object: still only a path segment.
    assert_eq!(
        validate_entry(&patch(
            json!({"agent": {"context": {}}, "remove": ["/agent/context"]})
        )),
        Ok(())
    );
    let candidate = composed(
        json!(baseline()),
        json!({"agent": {"context": {}}, "remove": ["/agent/context"]}),
    )
    .unwrap();
    assert!(
        candidate["agent"]
            .as_object()
            .unwrap()
            .get("context")
            .is_none()
    );
}

// ---------------------------------------------------------------------------
// Both stages refuse the same patch identically
// ---------------------------------------------------------------------------

// The entry rules are re-run at intake, so a patch the entry should have
// refused is refused the same way there: neither stage invents its own.
#[test]
fn entry_refusals_are_identical_at_intake() {
    let cases: Vec<(Value, EntryError)> = vec![
        (json!({}), EntryError::Empty),
        (
            json!({"remove": ["/permission"]}),
            EntryError::PermissionRemoval { index: 0 },
        ),
        (
            json!({"remove": ["/a", "/a/b"]}),
            EntryError::OverlappingRemoval { index: 1, other: 0 },
        ),
        (
            json!({"x": 1, "remove": ["/x"]}),
            EntryError::WriteRemoveOverlap {
                index: 0,
                write: "/x".into(),
            },
        ),
        (json!({"remove": "/x"}), EntryError::MalformedRemove),
        (
            json!({"remove": ["x"]}),
            EntryError::MalformedPointer { index: 0 },
        ),
    ];
    assert_eq!(cases.len(), 6);
    for (cfg, error) in cases {
        assert_eq!(
            validate_entry(&patch(cfg.clone())),
            Err(error.clone()),
            "{cfg:?}"
        );
        assert_eq!(
            refused(json!(baseline()), cfg.clone()),
            ApplyError::Entry(error.clone()),
            "{cfg:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Sealed envelopes are one opaque leaf (CF-07, CF-17)
// ---------------------------------------------------------------------------

// @proves CF-07 CF-17 — an envelope is replaced whole; the old one's
// `kid`/`nonce`/`ct` never leak into the result, so no mixed envelope.
#[test]
fn an_envelope_replaces_the_old_envelope_whole() {
    let old = sealed("old");
    let new = json!({"$secret": {"kid": "rotated", "nonce": "BBBBBBBBBBBBBBBB", "ct": "new"}});
    let base = json!({"permission": {"reviewer": {"model": {"api_key": old, "name": "m"}}}});
    let cfg = json!({"permission": {"reviewer": {"model": {"api_key": new}}}});
    let candidate = composed(base, cfg).unwrap();
    assert_eq!(candidate["permission"]["reviewer"]["model"]["api_key"], new);
    assert_eq!(candidate["permission"]["reviewer"]["model"]["name"], "m");
    // The result is exactly the new envelope: no stale nonce or kid.
    assert_eq!(
        candidate["permission"]["reviewer"]["model"]["api_key"]["$secret"]["nonce"],
        "BBBBBBBBBBBBBBBB"
    );
    assert_eq!(
        candidate["permission"]["reviewer"]["model"]["api_key"]["$secret"]["kid"],
        "rotated"
    );
}

// An envelope on either side is a leaf, so an envelope and a plain object
// never merge into one another: the new value wins as a whole.
#[test]
fn an_envelope_and_a_plain_object_never_merge() {
    let env = sealed("x");
    // Plain object in the baseline, envelope written: the envelope wins whole.
    let candidate = composed(json!({"k": {"a": 1, "b": 2}}), json!({"k": env})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"k": env}));
    // Envelope in the baseline, plain object written: the object wins whole.
    let candidate = composed(json!({"k": env}), json!({"k": {"a": 1}})).unwrap();
    assert_eq!(Value::Object(candidate), json!({"k": {"a": 1}}));
    // A `$enc` transport envelope is read the same way.
    let candidate = composed(
        json!({"k": sealed("old")}),
        json!({"k": {"$enc": "AHIAAAA"}}),
    )
    .unwrap();
    assert_eq!(Value::Object(candidate), json!({"k": {"$enc": "AHIAAAA"}}));
    // Two keys is not an envelope, so the baseline side is a plain object;
    // but the written side is a single-`$secret` envelope, and an envelope
    // on either side replaces whole: the two-key object does not survive.
    let candidate = composed(
        json!({"k": {"$secret": {"ct": "a"}, "other": 1}}),
        json!({"k": {"$secret": {"ct": "b"}}}),
    )
    .unwrap();
    assert_eq!(
        Value::Object(candidate),
        json!({"k": {"$secret": {"ct": "b"}}})
    );
    // Two plain objects that merely carry a `$secret`-named key with other
    // keys on both sides merge as objects.
    let candidate = composed(
        json!({"k": {"$secret": {"ct": "a"}, "other": 1}}),
        json!({"k": {"$secret": {"ct": "b"}, "more": 2}}),
    )
    .unwrap();
    assert_eq!(
        Value::Object(candidate),
        json!({"k": {"$secret": {"ct": "b"}, "other": 1, "more": 2}})
    );
}

// A removal path may not pass through an envelope: its members are not
// configuration members. Removing the envelope itself is an ordinary removal.
#[test]
fn a_removal_path_cannot_pass_through_an_envelope() {
    let base = json!({"permission": {"reviewer": {"model": {"api_key": sealed("x")}}}});
    for path in [
        "/permission/reviewer/model/api_key/$secret/ct",
        "/permission/reviewer/model/api_key/$secret",
    ] {
        assert_eq!(
            refused(base.clone(), json!({"remove": [path]})),
            ApplyError::ThroughNonObject { index: 0 },
            "{path}"
        );
    }
    // The envelope as a leaf member is removable.
    let base =
        json!({"permission": {"reviewer": {"model": {"api_key": sealed("x"), "name": "m"}}}});
    let candidate = composed(
        base,
        json!({"remove": ["/permission/reviewer/model/api_key"]}),
    )
    .unwrap();
    assert_eq!(
        candidate["permission"]["reviewer"]["model"],
        json!({"name": "m"})
    );
}

// An envelope written under a merge container is one written leaf: it
// overlaps a removal of itself or its ancestor, and a removal that would
// descend into it is already an overlap at the entry, since the envelope is
// the written member and that removal's path runs below it.
#[test]
fn a_written_envelope_is_one_write_point() {
    let cfg = json!({"k": {"api_key": sealed("x")}, "remove": ["/k/api_key"]});
    assert_eq!(
        entry_refused(cfg),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/k/api_key".into()
        }
    );
    // A removal below the envelope: the entry already sees the envelope as
    // the written member, so the path below it overlaps that write.
    let cfg = json!({"k": {"api_key": sealed("x")}, "remove": ["/k/api_key/$secret/ct"]});
    assert_eq!(
        entry_refused(cfg),
        EntryError::WriteRemoveOverlap {
            index: 0,
            write: "/k/api_key".into()
        }
    );
    // With no write, the same path is an intake refusal on the baseline.
    let base = json!({"k": {"api_key": sealed("old")}});
    assert_eq!(
        refused(base, json!({"remove": ["/k/api_key/$secret/ct"]})),
        ApplyError::ThroughNonObject { index: 0 }
    );
}

// ---------------------------------------------------------------------------
// The journal delta: diff(baseline, candidate) and its round trip
// ---------------------------------------------------------------------------

fn delta(baseline: Value, candidate: Value) -> Option<Map<String, Value>> {
    diff(&object(baseline), &object(candidate), &ByteEqual).unwrap()
}

/// The round-trip property: applying the diff to the baseline gives back
/// the candidate exactly, and the diff itself passes the entry rules.
fn round_trips(baseline: Value, candidate: Value) -> Map<String, Value> {
    let patch = delta(baseline.clone(), candidate.clone())
        .unwrap_or_else(|| panic!("expected a change: {baseline:?} -> {candidate:?}"));
    validate_entry(&patch).expect("a generated diff must pass the entry rules");
    let restored = composed(baseline, Value::Object(patch.clone())).unwrap();
    assert_eq!(Value::Object(restored), candidate);
    patch
}

// @proves journal.md "比较时，两边都是对象就逐字段向下比较。新增字段写入完整值，
// 数组或标量变化写入完整新值，类型变化写入新值"
#[test]
fn a_diff_descends_into_objects_and_writes_leaves_whole() {
    let patch = round_trips(
        json!({"a": {"b": 1, "c": "x", "keep": true}, "gone": 1}),
        json!({"a": {"b": 2, "c": [1, 2], "keep": true, "new": {"deep": 1}}}),
    );
    assert_eq!(
        Value::Object(patch),
        json!({"a": {"b": 2, "c": [1, 2], "new": {"deep": 1}}, "remove": ["/gone"]})
    );
}

// @proves journal.md "删除整个对象时只记录该对象的路径"
#[test]
fn a_vanished_object_is_recorded_by_its_own_path_only() {
    let patch = round_trips(
        json!({"agent": {"label": "x", "context": {"trigger_ratio": 0.8}}, "keep": 1}),
        json!({"keep": 1}),
    );
    assert_eq!(Value::Object(patch), json!({"remove": ["/agent"]}));
    // Nested: only the top of the vanished subtree, never its members.
    let patch = round_trips(json!({"a": {"b": {"c": 1, "d": 2}}}), json!({"a": {}}));
    assert_eq!(Value::Object(patch), json!({"remove": ["/a/b"]}));
}

// @proves journal.md "目标仍保留空对象时，只删除它的成员"
#[test]
fn an_object_kept_but_emptied_is_recorded_by_removing_its_members() {
    let patch = round_trips(
        json!({"agent": {"label": "x", "name": "y", "context": {"trigger_ratio": 0.8}}}),
        json!({"agent": {}}),
    );
    assert_eq!(
        Value::Object(patch),
        json!({"remove": ["/agent/context", "/agent/label", "/agent/name"]})
    );
    // A nested empty parent survives; its vanished sibling is recorded too.
    let patch = round_trips(
        json!({"agent": {"context": {"trigger_ratio": 0.8}, "name": "y"}}),
        json!({"agent": {"context": {}}}),
    );
    assert_eq!(
        Value::Object(patch),
        json!({"remove": ["/agent/context/trigger_ratio", "/agent/name"]})
    );
    // Only the emptied parent, nothing else around it.
    let patch = round_trips(
        json!({"agent": {"context": {"trigger_ratio": 0.8}}}),
        json!({"agent": {"context": {}}}),
    );
    assert_eq!(
        Value::Object(patch),
        json!({"remove": ["/agent/context/trigger_ratio"]})
    );
}

// A new empty object in the candidate is a declared member and is written
// as the empty object; applying it declares the empty member.
#[test]
fn a_new_empty_object_is_written_as_an_empty_member() {
    let patch = round_trips(json!({"a": 1}), json!({"a": 1, "extra": {}}));
    assert_eq!(Value::Object(patch), json!({"extra": {}}));
    // Baseline had the member as a scalar: a type change writes the new value.
    let patch = round_trips(json!({"x": "s"}), json!({"x": {}}));
    assert_eq!(Value::Object(patch), json!({"x": {}}));
}

// @proves journal.md "配置等价时省略 config_patch，保留原配置来源"
#[test]
fn equivalent_declarations_produce_no_diff() {
    assert_eq!(delta(json!({}), json!({})), None);
    assert_eq!(delta(json!({"a": 1}), json!({"a": 1})), None);
    // Key order does not matter.
    assert_eq!(
        delta(json!({"a": 1, "b": 2}), json!({"b": 2, "a": 1})),
        None
    );
    assert_eq!(
        delta(
            json!({"a": {"x": 1, "y": 2}}),
            json!({"a": {"y": 2, "x": 1}})
        ),
        None
    );
    // Ordered arrays do matter.
    assert!(delta(json!({"a": [1, 2]}), json!({"a": [2, 1]})).is_some());
    // A null member is a declaration: absent vs null is a change.
    assert!(delta(json!({"a": 1}), json!({"a": null})).is_some());
    // An empty object kept empty is equivalent.
    assert_eq!(delta(json!({"a": {}}), json!({"a": {}})), None);
}

// @proves journal.md "首次配置以空配置为基准，记录全部新增字段"
#[test]
fn a_first_configuration_is_diffed_against_the_empty_baseline() {
    let candidate = json!({"agent": {"label": "x"}, "permission": {"preset": "readonly"}});
    let patch = round_trips(json!({}), candidate.clone());
    // No `remove` key is emitted when nothing was removed.
    assert!(patch.get("remove").is_none());
    assert_eq!(Value::Object(patch), candidate);
}

// A pure removal is a real change: writes are empty, `remove` is not.
#[test]
fn a_pure_removal_is_a_diff() {
    let patch = round_trips(json!({"a": 1, "b": 2}), json!({"b": 2}));
    assert_eq!(Value::Object(patch), json!({"remove": ["/a"]}));
}

// @proves execution-config "成员名中的 / 写成 ~1，~ 写成 ~0"
#[test]
fn diff_pointers_are_escaped_and_round_trip() {
    let patch = round_trips(
        json!({"a/b": {"~x": 1, "c": 2}, "plain": 3}),
        json!({"a/b": {"c": 2}}),
    );
    assert_eq!(
        Value::Object(patch),
        json!({"remove": ["/a~1b/~0x", "/plain"]})
    );
    // Only the escaped member.
    let patch = round_trips(json!({"a/b": {"~x": 1, "c": 2}}), json!({"a/b": {"c": 2}}));
    assert_eq!(Value::Object(patch), json!({"remove": ["/a~1b/~0x"]}));
    // A new member with an escaped name is written under the literal key.
    let patch = round_trips(json!({}), json!({"a/b": {"~": 1}}));
    assert_eq!(Value::Object(patch), json!({"a/b": {"~": 1}}));
}

// An envelope change is written whole, as one leaf; an unchanged envelope
// is not a change. Byte equality is the default.
#[test]
fn an_envelope_in_the_diff_is_one_leaf() {
    let patch = round_trips(
        json!({"permission": {"reviewer": {"model": {"api_key": sealed("old"), "name": "m"}}}}),
        json!({"permission": {"reviewer": {"model": {"api_key": sealed("new"), "name": "m"}}}}),
    );
    assert_eq!(
        Value::Object(patch),
        json!({"permission": {"reviewer": {"model": {"api_key": sealed("new")}}}})
    );
    // Identical envelopes: equivalent.
    let base = json!({"k": sealed("same")});
    assert_eq!(delta(base.clone(), base), None);
    // Envelope → plain object is a type change written whole.
    let patch = round_trips(json!({"k": sealed("x")}), json!({"k": {"a": 1}}));
    assert_eq!(Value::Object(patch), json!({"k": {"a": 1}}));
}

// Two envelopes of one secret but different nonce: the supplied equivalence
// says they are equal, so the baseline envelope is kept and nothing is a
// change. With byte equality the same pair is a change. The module itself
// never opens either envelope.
#[test]
fn secret_equivalence_decides_whether_resealed_envelopes_are_a_change() {
    struct SamePlaintext;
    impl SecretEquivalence for SamePlaintext {
        fn same_secret(&self, baseline: &Value, candidate: &Value) -> Result<bool, StoreError> {
            // Stand-in for a decrypting comparison: same `ct` means same secret.
            Ok(baseline["$secret"]["ct"] == candidate["$secret"]["ct"])
        }
    }
    let resealed =
        |nonce: &str| json!({"$secret": {"kid": "k", "nonce": nonce, "ct": "same-plaintext"}});
    let base = json!({"k": resealed("AAAAAAAAAAAAAAAA")});
    let candidate = json!({"k": resealed("BBBBBBBBBBBBBBBB"), "other": 1});
    // Byte equality records the envelope as changed.
    let patch = delta(base.clone(), candidate.clone()).unwrap();
    assert_eq!(
        Value::Object(patch),
        json!({"k": resealed("BBBBBBBBBBBBBBBB"), "other": 1})
    );
    // The decrypting equivalence keeps the baseline envelope.
    let patch = diff(
        &object(base.clone()),
        &object(candidate.clone()),
        &SamePlaintext,
    )
    .unwrap()
    .unwrap();
    assert_eq!(Value::Object(patch), json!({"other": 1}));
    // And only the envelope, no other change, is equivalent.
    let same = json!({"k": resealed("BBBBBBBBBBBBBBBB")});
    assert!(
        diff(&object(base), &object(same), &SamePlaintext)
            .unwrap()
            .is_none()
    );
}

// A comparator that cannot open an envelope fails the whole diff: the
// transaction must not record a change it cannot judge.
#[test]
fn an_unopenable_envelope_fails_the_diff_instead_of_recording_a_change() {
    struct Unopenable;
    impl SecretEquivalence for Unopenable {
        fn same_secret(&self, _: &Value, _: &Value) -> Result<bool, StoreError> {
            Err(StoreError::InconsistentState)
        }
    }
    let base = json!({"k": sealed("a")});
    let candidate = json!({"k": sealed("b"), "other": 1});
    assert!(matches!(
        diff(&object(base), &object(candidate), &Unopenable),
        Err(StoreError::InconsistentState)
    ));
    // No envelope pair is compared, so the comparator is never consulted.
    assert_eq!(
        diff(
            &object(json!({"a": 1})),
            &object(json!({"a": 2})),
            &Unopenable
        )
        .unwrap(),
        Some(object(json!({"a": 2})))
    );
}

// @proves journal.md "有顺序语义的数组按顺序比较" — and inside a written
// array, an index whose envelopes agree keeps the baseline envelope.
#[test]
fn arrays_compare_in_order_and_keep_agreeing_envelopes_when_written() {
    struct SamePlaintext;
    impl SecretEquivalence for SamePlaintext {
        fn same_secret(&self, baseline: &Value, candidate: &Value) -> Result<bool, StoreError> {
            Ok(baseline["$secret"]["ct"] == candidate["$secret"]["ct"])
        }
    }
    let model = |id: &str, nonce: &str, max: i64| json!({"id": id, "max_tokens": max, "api_key": {"$secret": {"kid": "k", "nonce": nonce, "ct": "same"}}});
    // Order is semantic: swapped entries are a change.
    let base = json!({"models": [model("deep", "A", 1), model("fast", "B", 1)]});
    let swapped = json!({"models": [model("fast", "B", 1), model("deep", "A", 1)]});
    assert!(delta(base, swapped).is_some());
    // Same order, same content, re-sealed envelopes: equivalent.
    let base = json!({"models": [model("deep", "A", 1)]});
    let resealed = json!({"models": [model("deep", "B", 1)]});
    assert_eq!(
        delta(base.clone(), resealed.clone()).unwrap()["models"][0]["api_key"]["$secret"]["nonce"],
        "B"
    );
    assert!(
        diff(&object(base.clone()), &object(resealed), &SamePlaintext)
            .unwrap()
            .is_none()
    );
    // One index changed: the whole array is written, and the agreeing
    // index keeps the BASELINE envelope.
    let changed = json!({"models": [model("deep", "B", 2)]});
    let patch = diff(&object(base), &object(changed), &SamePlaintext)
        .unwrap()
        .unwrap();
    assert_eq!(patch["models"][0]["max_tokens"], 2);
    assert_eq!(patch["models"][0]["api_key"]["$secret"]["nonce"], "A");
    // A length change writes the whole array; nothing to re-align.
    let base = json!({"models": [model("deep", "A", 1)]});
    let grown = json!({"models": [model("deep", "A", 1), model("fast", "B", 1)]});
    let patch = delta(base, grown).unwrap();
    assert_eq!(patch["models"].as_array().unwrap().len(), 2);
    // Two indexes, each with its own envelope: only the agreeing one is kept.
    let base = json!({"models": [model("deep", "A", 1), model("fast", "C", 1)]});
    let both = json!({"models": [model("deep", "B", 1), model("fast", "D", 1)]});
    let patch = diff(&object(base), &object(both), &SamePlaintext).unwrap();
    assert!(patch.is_none(), "both indexes agree under the comparator");
}

// A generated diff passes the entry rules in every shape above, so the
// journal never carries a patch the intake would refuse.
#[test]
fn every_generated_diff_passes_the_entry_rules() {
    let cases: Vec<(Value, Value)> = vec![
        (json!({}), json!({"a": {"b": [1]}})),
        (json!({"a": {"b": 1}}), json!({"a": {}})),
        (json!({"a": {"b": 1}}), json!({})),
        (json!({"a": 1, "b": 2}), json!({"b": 3, "c": 4})),
        (json!({"a/b": 1}), json!({"a~1b": 1})),
        (json!({"x": sealed("a")}), json!({"x": sealed("b")})),
    ];
    assert_eq!(cases.len(), 6);
    for (base, candidate) in cases {
        if let Some(patch) = delta(base.clone(), candidate.clone()) {
            assert_eq!(validate_entry(&patch), Ok(()), "{base:?} -> {candidate:?}");
            assert_eq!(
                Value::Object(composed(base, Value::Object(patch)).unwrap()),
                candidate
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Replay: one `input.received` row, by version and by key
// ---------------------------------------------------------------------------

fn fields_of(content: &Value) -> BTreeMap<String, &'static RawValue> {
    // Leak is fine in a test: the map only needs to outlive the assertion.
    let text: &'static str = Box::leak(content.to_string().into_boxed_str());
    serde_json::from_str(text).unwrap()
}

fn legacy_fold(
    raw: &RawValue,
    previous: Option<Map<String, Value>>,
) -> Result<Map<String, Value>, StoreError> {
    // The real legacy fold; it refuses a delta without a baseline.
    crate::store::admission::replay::fold_plain_config(raw, previous)
}

// A row with no configuration change leaves the running baseline untouched,
// so the row after it still finds that baseline. (Taking the baseline on a
// no-change row is how an earlier version of this function broke v1
// omission replay.)
#[test]
fn replay_row_leaves_the_baseline_untouched_on_a_row_without_a_change() {
    let mut config = Some(object(json!({"a": 1})));
    let row = fields_of(&json!({"kind": "user_message", "request_id": "omitted"}));
    assert_eq!(replay_row(&row, 1, &mut config, legacy_fold).unwrap(), None);
    assert_eq!(Value::Object(config.clone().unwrap()), json!({"a": 1}));
    // The next row, a legacy delta, still has its baseline.
    let delta = json!({"config": {"__delta__": true, "changed": {"b": 2}, "removed": []}});
    let row = fields_of(&delta);
    let full = replay_row(&row, 1, &mut config, legacy_fold)
        .unwrap()
        .unwrap();
    assert_eq!(Value::Object(full), json!({"a": 1, "b": 2}));
    assert!(config.is_none(), "the baseline was consumed by the fold");
}

// Versions 1–3 never carry the recursive encoding: a row of those versions
// with `config_patch` is refused, whatever else is on it. Only `config` is
// read there, folded with the legacy fold.
#[test]
fn replay_row_on_older_versions_refuses_the_recursive_key() {
    let mut config = Some(object(json!({"agent": {"name": "a"}})));
    // A version-3 row with the recursive key: refused.
    let row = fields_of(&json!({"config_patch": {"agent": {"label": "x"}}}));
    assert!(matches!(
        replay_row(&row, 3, &mut config, legacy_fold),
        Err(StoreError::InconsistentState)
    ));
    assert_eq!(
        Value::Object(config.clone().unwrap()),
        json!({"agent": {"name": "a"}}),
        "the baseline is untouched by a refused row"
    );
    // A version-3 row with both keys: refused.
    let row = fields_of(&json!({"config_patch": {"b": 1}, "config": {}}));
    assert!(matches!(
        replay_row(&row, 3, &mut config, legacy_fold),
        Err(StoreError::InconsistentState)
    ));
    // A version-3 row with the legacy key still folds as before.
    let row =
        fields_of(&json!({"config": {"__delta__": true, "changed": {"b": 2}, "removed": []}}));
    let full = replay_row(&row, 3, &mut config, legacy_fold)
        .unwrap()
        .unwrap();
    assert_eq!(Value::Object(full), json!({"agent": {"name": "a"}, "b": 2}));
}

// From version 4 on, the row is parsed by version alone.
#[test]
fn replay_row_from_version_four_reads_only_the_recursive_key() {
    let mut config = Some(object(json!({"a": 1})));
    let row = fields_of(&json!({"config_patch": {"b": 2}}));
    let full = replay_row(&row, 4, &mut config, legacy_fold)
        .unwrap()
        .unwrap();
    assert_eq!(
        Value::Object(full),
        json!({"a": 1, "b": 2, "__input_format": 2})
    );
    // A legacy `config` key on a version-4 row is refused.
    let mut config = Some(object(json!({"a": 1})));
    let row = fields_of(&json!({"config": {}}));
    assert!(matches!(
        replay_row(&row, 4, &mut config, legacy_fold),
        Err(StoreError::InconsistentState)
    ));
    // A version-4 row with neither key carries no change.
    let row = fields_of(&json!({"kind": "user_message"}));
    assert_eq!(replay_row(&row, 4, &mut config, legacy_fold).unwrap(), None);
}

// ---------------------------------------------------------------------------
// Consumed confirmation: a retry of a patch row is judged by applying the
// recorded patch onto the baseline it was applied to, at the row's version
// ---------------------------------------------------------------------------

/// A `ConfigFact` for `verify_consumed`, digest included.
fn fact(seq: u64, format: i64, kind: &str, content: &str) -> ConfigFact {
    ConfigFact {
        seq,
        kind: kind.to_owned(),
        content: content.to_owned(),
        digest: crate::store::journal::content_digest(content),
        format,
    }
}

/// The history a patch row was applied onto: a creation row and one
/// complete `input.received` carrying `base`. Sequences must strictly
/// increase, as in a real journal.
fn history_before(base: &Value) -> Vec<ConfigFact> {
    let received = json!({
        "kind": "user_message", "source": "inbox", "title": "t", "wake": true,
        "messages": [{"role": "user", "content": "start", "timestamp": 1.0, "metadata": {},
                      "origin": "user", "attachments": []}],
        "compaction_intent": false, "into_model_input": true, "request_id": "start",
        "source_principal": {"product_id": "p", "product_auth_version": "1", "product_key_version": "1"},
        "config": base,
    });
    vec![
        fact(1, 3, "session.created", "{}"),
        fact(2, 3, "input.received", &received.to_string()),
    ]
}

/// The `input.received` row a patch leaves behind: `PlainInput` shape with
/// the recorded diff under `config_patch`.
fn patch_row(request_id: &str, body: &str, recorded: &Value) -> String {
    json!({
        "kind": "user_message", "source": "inbox", "title": body, "wake": true,
        "messages": [{"role": "user", "content": body, "timestamp": 5.0, "metadata": {},
                      "origin": "user", "attachments": []}],
        "compaction_intent": false, "into_model_input": true, "request_id": request_id,
        "source_principal": {"product_id": "p", "product_auth_version": "1", "product_key_version": "1"},
        "config_patch": recorded,
    })
    .to_string()
}

/// The retry request: the same patch, re-submitted under the same identity.
fn retry(request_id: &str, body: &str, patch: &Value) -> AdmitMessage {
    let prepared = PreparedUserMessage {
        product: ProductSource {
            product_id: "p",
            product_auth_version: 1,
            product_key_version: 1,
            expires_at: f64::MAX,
        },
        session_id: "s",
        agent_id: "m",
        request_id,
        body,
        title: None,
        config: &Map::new(),
        metadata: None,
    };
    let pending = PendingMessage::patch(prepared, patch.as_object().unwrap()).unwrap();
    AdmitMessage::pending("m".into(), format!("product-input:{request_id}"), pending)
}

const BASE: &str = r#"{"agent":{"name":"a","label":"old"},"permission":{"preset":"readonly"}}"#;

// The same patch, re-submitted under the same identity, is confirmed: the
// recorded diff is applied onto the baseline it was applied to and the
// retry's patch applied onto the same baseline gives the same candidate.
#[test]
fn a_retry_of_the_same_patch_is_confirmed_against_its_own_baseline() {
    let patch = json!({"agent": {"label": "new"}});
    let row = patch_row("r1", "hello", &patch);
    let consumed = fact(
        2,
        crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION,
        "input.received",
        &row,
    );
    let received_at = verify_consumed(&retry("r1", "hello", &patch), &consumed, || {
        Ok(history_before(&serde_json::from_str(BASE).unwrap()))
    })
    .unwrap();
    assert_eq!(received_at, 5.0);
}

// A different patch under the same identity is a conflict.
#[test]
fn a_retry_with_a_different_patch_under_the_same_identity_conflicts() {
    let row = patch_row("r1", "hello", &json!({"agent": {"label": "new"}}));
    let consumed = fact(
        2,
        crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION,
        "input.received",
        &row,
    );
    let error = verify_consumed(
        &retry("r1", "hello", &json!({"agent": {"label": "OTHER"}})),
        &consumed,
        || Ok(history_before(&serde_json::from_str(BASE).unwrap())),
    )
    .unwrap_err();
    assert!(matches!(error, StoreError::RequestConflict), "{error:?}");
}

// A patch equivalent to the baseline records no diff. Its retry is confirmed
// by the same rule: nothing recorded, and the retry's patch also composes to
// the baseline.
#[test]
fn a_retry_of_an_equivalent_patch_is_confirmed() {
    let base: Value = serde_json::from_str(BASE).unwrap();
    // `{"agent":{"name":"a"}}` writes the value the baseline already has.
    let patch = json!({"agent": {"name": "a"}});
    let mut row: Value = serde_json::from_str(&patch_row("r1", "hello", &patch)).unwrap();
    row.as_object_mut().unwrap().remove("config_patch");
    let consumed = fact(
        2,
        crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION,
        "input.received",
        &row.to_string(),
    );
    verify_consumed(&retry("r1", "hello", &patch), &consumed, || {
        Ok(history_before(&base))
    })
    .unwrap();
}

// A damaged recorded patch (a removal through an array) is refused as
// inconsistent history rather than confirmed or reported as a conflict.
#[test]
fn a_damaged_recorded_patch_is_inconsistent_history() {
    let row = patch_row("r1", "hello", &json!({"remove": ["/permission/preset/x"]}));
    let consumed = fact(
        2,
        crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION,
        "input.received",
        &row,
    );
    let error = verify_consumed(
        &retry("r1", "hello", &json!({"remove": ["/permission/preset/x"]})),
        &consumed,
        || Ok(history_before(&serde_json::from_str(BASE).unwrap())),
    )
    .unwrap_err();
    assert!(matches!(error, StoreError::InconsistentState), "{error:?}");
}

// Evidence for the sealed-value seam in consumed confirmation: with byte
// equality (no injected comparator yet) a retry carrying a re-sealed same
// secret is judged a conflict, because the composed candidate differs in
// nonce from the recorded one. The production comparator turns this into a
// confirmation; the assertion is on the byte level so the flip is visible.
#[test]
fn a_retry_with_a_resealed_same_secret_conflicts_until_a_comparator_is_injected() {
    let envelope = |nonce: &str| json!({"$secret": {"kid": "k", "nonce": nonce, "ct": "same"}});
    let mut base: Value = serde_json::from_str(BASE).unwrap();
    base["models"] = json!([{"id": "deep", "api_key": envelope("AAAAAAAAAAAAAAAA")}]);
    let patch = json!({"models": [{"id": "deep", "api_key": envelope("AAAAAAAAAAAAAAAA")}]});
    let row = patch_row("r1", "hello", &patch);
    let consumed = fact(
        3,
        crate::store::journal::PATCH_JOURNAL_FORMAT_VERSION,
        "input.received",
        &row,
    );
    // Same plaintext, re-sealed with a new nonce.
    let resealed = json!({"models": [{"id": "deep", "api_key": envelope("BBBBBBBBBBBBBBBB")}]});
    let error = verify_consumed(&retry("r1", "hello", &resealed), &consumed, || {
        Ok(history_before(&base))
    })
    .unwrap_err();
    assert!(matches!(error, StoreError::RequestConflict), "{error:?}");
    // The identical bytes are confirmed, as a control.
    verify_consumed(&retry("r1", "hello", &patch), &consumed, || {
        Ok(history_before(&base))
    })
    .unwrap();
}

// ---------------------------------------------------------------------------
// Display
// ---------------------------------------------------------------------------

#[test]
fn refusals_render_a_stable_reason_naming_the_item() {
    assert_eq!(
        EntryError::Empty.to_string(),
        "config_patch: expected a configuration field or a non-empty remove"
    );
    assert_eq!(
        EntryError::MalformedPointer { index: 2 }.to_string(),
        "config_patch.remove[2]: expected a JSON Pointer from the configuration root"
    );
    assert_eq!(
        EntryError::PermissionRemoval { index: 0 }.to_string(),
        "config_patch.remove[0]: the session permission declaration cannot be removed"
    );
    assert_eq!(
        EntryError::WriteRemoveOverlap {
            index: 1,
            write: "/agent/label".into()
        }
        .to_string(),
        "config_patch.remove[1]: overlaps the written member /agent/label"
    );
    assert_eq!(
        ApplyError::ThroughNonObject { index: 3 }.to_string(),
        "config_patch.remove[3]: the path crosses a member that is not an object"
    );
    assert_eq!(
        ApplyError::Entry(EntryError::OverlappingRemoval { index: 1, other: 0 }).to_string(),
        "config_patch.remove[1]: overlaps remove[0]"
    );
}

// ---------------------------------------------------------------------------
// Sealed-envelope equivalence, branch by branch. `realign` decides whether a
// candidate is the same *declaration* as the baseline; every branch here is
// a settled rule (execution-config.md "比较" + the sealed-value rulings),
// and these tests pin each one so the Store-side comparator can be injected
// without changing what counts as a change.
// ---------------------------------------------------------------------------

/// Same plaintext, different nonce: the stand-in for a decrypting comparator.
struct SamePlaintext;
impl SecretEquivalence for SamePlaintext {
    fn same_secret(&self, baseline: &Value, candidate: &Value) -> Result<bool, StoreError> {
        Ok(baseline["$secret"]["ct"] == candidate["$secret"]["ct"])
    }
}

/// Every envelope in a document is reported as damaged: the comparator
/// cannot open anything at all.
struct CannotOpen;
impl SecretEquivalence for CannotOpen {
    fn same_secret(&self, _: &Value, _: &Value) -> Result<bool, StoreError> {
        Err(StoreError::InconsistentState)
    }
}

fn resealed(nonce: &str, plaintext: &str) -> Value {
    json!({"$secret": {"kid": "k", "nonce": nonce, "ct": plaintext}})
}

#[test]
fn a_resealed_envelope_nested_deep_in_objects_is_equivalent() {
    let base = json!({"a": {"b": {"c": {"key": resealed("AAAAAAAAAAAAAAAA", "same")}}}});
    let same = json!({"a": {"b": {"c": {"key": resealed("BBBBBBBBBBBBBBBB", "same")}}}});
    // Equivalent at any depth: no change is recorded…
    assert!(
        diff(&object(base.clone()), &object(same.clone()), &SamePlaintext)
            .unwrap()
            .is_none()
    );
    // …and a real change elsewhere does not drag the envelope in.
    let mut changed = same.clone();
    changed["a"]["b"]["label"] = json!("new");
    let patch = diff(&object(base), &object(changed), &SamePlaintext)
        .unwrap()
        .unwrap();
    assert_eq!(
        Value::Object(patch),
        json!({"a": {"b": {"label": "new"}}}),
        "only the real change is recorded"
    );
}

#[test]
fn an_envelope_in_a_whole_written_array_keeps_the_baseline_envelope_at_the_same_position() {
    // Arrays are replaced as a whole. When the whole array is written and an
    // envelope at a position is equivalent to the one it replaces, the
    // persisted form keeps the baseline envelope (its nonce).
    let base = json!({"models": [
        {"id": "m1", "api_key": resealed("AAAAAAAAAAAAAAAA", "k1")},
        {"id": "m2", "api_key": resealed("CCCCCCCCCCCCCCCC", "k2")}
    ]});
    let same = json!({"models": [
        {"id": "m1", "api_key": resealed("BBBBBBBBBBBBBBBB", "k1")},
        {"id": "m2", "api_key": resealed("DDDDDDDDDDDDDDDD", "k2")}
    ]});
    // Equivalent: nothing recorded.
    assert!(
        diff(&object(base.clone()), &object(same.clone()), &SamePlaintext)
            .unwrap()
            .is_none()
    );
    // Byte equality, by contrast, records the whole array.
    let patch = delta(base.clone(), same.clone()).unwrap();
    assert_eq!(
        Value::Object(patch),
        json!({"models": same["models"].clone()}),
        "without a comparator the resealed array is a change"
    );
    // One real change in the array: the array is written as a whole, and the
    // equivalent envelope at its position is the baseline's.
    let mut changed = same.clone();
    changed["models"][1]["id"] = json!("m2-renamed");
    let patch = diff(&object(base), &object(changed), &SamePlaintext)
        .unwrap()
        .unwrap();
    assert_eq!(
        patch["models"][0]["api_key"]["$secret"]["nonce"],
        "AAAAAAAAAAAAAAAA"
    );
    assert_eq!(patch["models"][1]["id"], "m2-renamed");
}

#[test]
fn a_different_plaintext_at_the_same_array_position_is_a_change() {
    let base = json!({"models": [{"api_key": resealed("AAAAAAAAAAAAAAAA", "k1")}]});
    let rotated = json!({"models": [{"api_key": resealed("BBBBBBBBBBBBBBBB", "rotated")}]});
    let patch = diff(&object(base), &object(rotated), &SamePlaintext)
        .unwrap()
        .unwrap();
    assert_eq!(
        Value::Object(patch),
        json!({"models": [{"api_key": resealed("BBBBBBBBBBBBBBBB", "rotated")}]}),
        "a rotated secret is written with its new envelope"
    );
}

#[test]
fn array_order_is_compared_positionally() {
    let a = resealed("AAAAAAAAAAAAAAAA", "a");
    let b = resealed("CCCCCCCCCCCCCCCC", "b");
    let base = json!({"models": [{"api_key": a}, {"api_key": b}]});
    // Same envelopes, other order: a change (order carries meaning).
    let swapped = json!({"models": [{"api_key": b}, {"api_key": a}]});
    let patch = diff(&object(base.clone()), &object(swapped), &SamePlaintext)
        .unwrap()
        .unwrap();
    assert_eq!(
        Value::Object(patch),
        json!({"models": [{"api_key": b}, {"api_key": a}]}),
        "the swapped order is recorded as written"
    );
    // Different length: a change, whatever the envelopes say.
    let shorter = json!({"models": [{"api_key": a}]});
    let patch = diff(&object(base), &object(shorter), &SamePlaintext)
        .unwrap()
        .unwrap();
    assert_eq!(Value::Object(patch), json!({"models": [{"api_key": a}]}));
}

#[test]
fn an_envelope_replaced_by_a_plain_value_and_vice_versa_is_a_change_without_opening() {
    // A sealed envelope is one opaque leaf; a plain value at its place is a
    // different declaration. The comparator is not consulted: there is no
    // pair of envelopes to open.
    let base = json!({"key": resealed("AAAAAAAAAAAAAAAA", "same"), "plain": "x"});
    let as_plain = json!({"key": "now-plain", "plain": resealed("BBBBBBBBBBBBBBBB", "same")});
    let patch = diff(&object(base), &object(as_plain), &CannotOpen)
        .expect("a type change never reaches the comparator")
        .unwrap();
    assert_eq!(
        Value::Object(patch),
        json!({"key": "now-plain", "plain": resealed("BBBBBBBBBBBBBBBB", "same")})
    );
}

#[test]
fn a_comparator_that_cannot_open_fails_the_whole_comparison() {
    // One damaged envelope is a fault of the transaction, never a verdict on
    // the input: `diff` returns the error and records nothing.
    let base = json!({"key": resealed("AAAAAAAAAAAAAAAA", "same"), "other": 1});
    let candidate = json!({"key": resealed("BBBBBBBBBBBBBBBB", "same"), "other": 2});
    assert!(matches!(
        diff(&object(base), &object(candidate), &CannotOpen),
        Err(StoreError::InconsistentState)
    ));
}

#[test]
fn input_patch_checks_new_resource_references_on_the_composed_catalogue() {
    let Value::Object(base) = json!({"devices":{"list":[{"id":"build"}]}}) else {
        unreachable!()
    };
    let Value::Object(valid) =
        json!({"workspaces":{"list":[{"id":"code","device":"build","path":"/work"}]}})
    else {
        unreachable!()
    };
    assert!(super::apply_input(&base, &valid).is_ok());

    let Value::Object(invalid) =
        json!({"agent":{"skills":[{"name":"review","device":"missing","path":"/skills"}]}})
    else {
        unreachable!()
    };
    assert_eq!(
        super::apply_input(&base, &invalid),
        Err("agent.skills: unknown or ambiguous source device reference")
    );
}
