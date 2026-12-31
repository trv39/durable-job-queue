// DAG validator performing dependency checks and Kahn's topological sort for cycle detection at submission time.
package dag

import (
	"fmt"
	"strings"

	"s6-durable-job-queue/internal/domain"
)

func Validate(req domain.SubmitWorkflowRequest) ([]string, error) {
	if len(req.Steps) == 0 {
		return nil, fmt.Errorf("%w: workflow must contain at least one step", domain.ErrInvalidDAG)
	}

	policy := req.FailurePolicy
	if policy == "" {
		policy = domain.FailurePolicyCancelDownstream
	}
	if policy != domain.FailurePolicyCancelDownstream && policy != domain.FailurePolicyFailFast {
		return nil, fmt.Errorf("%w: unsupported failure policy %q", domain.ErrInvalidDAG, policy)
	}

	stepKeys := make(map[string]struct{}, len(req.Steps))
	for _, step := range req.Steps {
		if strings.TrimSpace(step.Key) == "" {
			return nil, fmt.Errorf("%w: step key is required", domain.ErrInvalidDAG)
		}
		if strings.TrimSpace(step.Type) == "" {
			return nil, fmt.Errorf("%w: step %q requires a job type", domain.ErrInvalidDAG, step.Key)
		}
		if _, exists := stepKeys[step.Key]; exists {
			return nil, fmt.Errorf("%w: duplicate step key %q", domain.ErrInvalidDAG, step.Key)
		}
		stepKeys[step.Key] = struct{}{}
	}

	children := make(map[string][]string, len(req.Steps))
	inDegree := make(map[string]int, len(req.Steps))
	for _, step := range req.Steps {
		inDegree[step.Key] = 0
	}

	for _, step := range req.Steps {
		seenDep := make(map[string]struct{}, len(step.DependsOn))
		for _, dep := range step.DependsOn {
			if dep == step.Key {
				return nil, fmt.Errorf("%w: step %q cannot depend on itself", domain.ErrCycleDetected, step.Key)
			}
			if _, ok := stepKeys[dep]; !ok {
				return nil, fmt.Errorf("%w: step %q depends on unknown step %q", domain.ErrInvalidDAG, step.Key, dep)
			}
			if _, dup := seenDep[dep]; dup {
				return nil, fmt.Errorf("%w: step %q lists duplicate dependency %q", domain.ErrInvalidDAG, step.Key, dep)
			}
			seenDep[dep] = struct{}{}
			children[dep] = append(children[dep], step.Key)
			inDegree[step.Key]++
		}
	}

	queue := make([]string, 0, len(req.Steps))
	for _, step := range req.Steps {
		if inDegree[step.Key] == 0 {
			queue = append(queue, step.Key)
		}
	}

	order := make([]string, 0, len(req.Steps))
	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		order = append(order, curr)
		for _, next := range children[curr] {
			inDegree[next]--
			if inDegree[next] == 0 {
				queue = append(queue, next)
			}
		}
	}

	if len(order) != len(req.Steps) {
		return nil, domain.ErrCycleDetected
	}
	return order, nil
}
