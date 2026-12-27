import perennial
from perennial import (
    AsyncPerennial,
    CheckProblemCode,
    Definitions,
    Err,
    LiveCheckReport,
    LiveCheckPassed,
    NotChecked,
    NotTested,
    Ok,
    ReplayClean,
    ReplayFoundProblems,
    ReplayIncomplete,
    ReplayQuarantineGroup,
)

from .domain import BrokenReplayGroupView, DeployGateReport


def _broken_views(groups: tuple[ReplayQuarantineGroup, ...]) -> tuple[BrokenReplayGroupView, ...]:
    return tuple(
        BrokenReplayGroupView(
            workflow_name=grp.workflow_name,
            workflow_version=grp.workflow_version,
            first_difference=grp.first_difference,
            affected_runs=grp.total,
            sample_run_ids=tuple(r.to_text() for r in grp.runs),
        )
        for grp in groups
    )


def _unsafe_report(
    other_problems: list[str],
    *,
    replay_tested: int,
    replay_not_tested: int,
    broken_groups: tuple[BrokenReplayGroupView, ...],
) -> DeployGateReport:
    return DeployGateReport(
        safe_to_deploy=False,
        clock_violations=(),
        other_check_problems=tuple(other_problems),
        replay_tested=replay_tested,
        replay_not_tested=replay_not_tested,
        broken_groups=broken_groups,
    )


async def run_pre_deploy_gate(
    app: AsyncPerennial,
    definitions: Definitions,
    *,
    max_runs: int,
) -> DeployGateReport:
    clock_violations: list[str] = []
    other_problems: list[str] = []

    match perennial.check(definitions):
        case Ok():
            pass
        case Err(invalid):
            for prob in invalid.problems:
                msg = f"[{prob.code.value}] {prob.subject}: {prob.detail}"
                if prob.code is CheckProblemCode.DURABLE_BODY_READS_CLOCK:
                    clock_violations.append(msg)
                else:
                    other_problems.append(msg)

    if clock_violations or other_problems:
        return DeployGateReport(
            safe_to_deploy=False,
            clock_violations=tuple(clock_violations),
            other_check_problems=tuple(other_problems),
            replay_tested=0,
            replay_not_tested=0,
            broken_groups=(),
        )

    match await app.ops.check_live():
        case LiveCheckPassed():
            pass
        case LiveCheckReport(problems, findings):
            for prob in (*problems, *findings):
                other_problems.append(f"[{prob.code.value}] {prob.subject}: {prob.detail}")
        case NotChecked(refused):
            other_problems.append(f"[LIVE_CHECK_REFUSED:{refused.code.value}] {refused.detail}")

    match await app.ops.replay_test(max_runs=max_runs):
        case ReplayClean(report):
            return DeployGateReport(
                safe_to_deploy=not other_problems,
                clock_violations=(),
                other_check_problems=tuple(other_problems),
                replay_tested=report.tested,
                replay_not_tested=report.not_tested,
                broken_groups=(),
            )
        case ReplayFoundProblems(groups, report):
            return _unsafe_report(
                other_problems,
                replay_tested=report.tested,
                replay_not_tested=report.not_tested,
                broken_groups=_broken_views(groups),
            )
        case ReplayIncomplete(report):
            # Runs that were not tested can be runs that this build would quarantine, so the gate does not pass.
            other_problems.append(
                f"[REPLAY_INCOMPLETE] {len(report.could_not_test)} groups could not be tested, "
                f"{report.not_tested} runs were above max_runs"
            )
            return _unsafe_report(
                other_problems,
                replay_tested=report.tested,
                replay_not_tested=report.not_tested,
                broken_groups=(),
            )
        case NotTested(refused):
            other_problems.append(f"[REPLAY_REFUSED:{refused.code.value}] {refused.detail}")
            return _unsafe_report(
                other_problems,
                replay_tested=0,
                replay_not_tested=0,
                broken_groups=(),
            )
