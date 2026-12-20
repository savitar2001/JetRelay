package messaging

import (
	"fmt"

	"app/internal/task"
)

const (
	MissionDecisionSubject     = "mission.created.decision"
	MissionApprovalSubject     = "mission.created.approval"
	MissionScopedSubject       = "mission.created.scoped"
	MissionReadOnlySubject     = "mission.created.readonly"
	MissionResultStreamPattern = "result.mission.>"
	MissionResultSubject       = "result.mission"
)

func PolicyFromSubject(subject string) (task.Policy, error) {
	switch subject {
	case MissionDecisionSubject:
		return task.PolicyDecision, nil
	case MissionApprovalSubject:
		return task.PolicyApproval, nil
	case MissionScopedSubject:
		return task.PolicyScoped, nil
	case MissionReadOnlySubject:
		return task.PolicyReadOnly, nil
	default:
		return "", fmt.Errorf("no policy for subject %q", subject)
	}
}

func ResultSubjectFor(subjectSuffix string) string {
	return MissionResultSubject + "." + subjectSuffix
}
