#[cfg(test)]
mod id_tests {
    use super::*;

    fn task_id() -> TaskRunId {
        TaskRunId::of_core(horsies_core::refusal::TaskRunId::new(uuid::Uuid::from_u128(7)))
    }

    #[test]
    fn an_id_reads_back_from_its_text_to_an_equal_id() {
        let id = task_id();
        assert_eq!(id.to_string().parse::<TaskRunId>().expect("parses"), id);
    }

    #[test]
    fn an_id_of_the_core_converts_back_to_the_same_core_id() {
        let core = horsies_core::refusal::TaskRunId::new(uuid::Uuid::from_u128(9));
        assert_eq!(TaskRunId::of_core(core).to_core().uuid(), core.uuid());
    }

    #[test]
    fn a_text_of_another_kind_is_refused_with_its_code() {
        let workflow = WorkflowRunId::of_core(horsies_core::refusal::WorkflowRunId::new(uuid::Uuid::from_u128(1)));
        let refused = workflow.to_string().parse::<TaskRunId>().expect_err("another kind");
        assert_eq!(refused.code, crate::InvalidCallCode::TextOfAnotherKind);
    }

    #[test]
    fn a_malformed_text_is_refused_as_malformed() {
        let refused = "x".parse::<WorkflowRunId>().expect_err("malformed");
        assert_eq!(refused.code, crate::InvalidCallCode::TextFormMalformed);
    }

    #[test]
    fn an_id_serializes_as_its_text_and_reads_back() {
        let id = task_id();
        let json = serde_json::to_string(&id).expect("serializes");
        assert_eq!(json, format!("\"{id}\""));
        assert_eq!(serde_json::from_str::<TaskRunId>(&json).expect("reads"), id);
    }

    #[test]
    fn feed_positions_order_by_group_then_within_and_not_by_text() {
        let low = FeedPosition::of_core(FeedPositionText::end_of_group(2));
        let high = FeedPosition::of_core(FeedPositionText::end_of_group(10));
        assert!(low < high);
    }
}
