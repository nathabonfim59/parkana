package logql

import (
	"context"
	"slices"
	"text/template/parse"
)

// A vector grouping may request the level even when the grouping itself
// cannot be pushed into the child (e.g. max by (detected_level)).
type levelGroupKey struct{}

func groupNeedsLevel(ctx context.Context, group []string) bool {
	return slices.Contains(group, detectedLevel) || ctx.Value(levelGroupKey{}) != nil
}

func onlyLevelFilter(expr LabelFilterExpr) bool {
	switch f := expr.(type) {
	case *LabelFilterLeaf:
		return f.Label == detectedLevel && f.Value.Kind == StringValue
	case *LabelFilterBinary:
		return onlyLevelFilter(f.LHS) && onlyLevelFilter(f.RHS)
	}
	return false
}

func filterNeedsLevel(expr LabelFilterExpr) bool {
	switch f := expr.(type) {
	case *LabelFilterLeaf:
		return f.Label == detectedLevel
	case *LabelFilterBinary:
		return filterNeedsLevel(f.LHS) || filterNeedsLevel(f.RHS)
	}
	return false
}

func stageNeedsLevel(st Stage) bool {
	target := func(t DropTarget) bool {
		return t.Name == detectedLevel || t.Matcher != nil && t.Matcher.Name == detectedLevel
	}
	switch s := st.(type) {
	case LabelFilterExpr:
		return filterNeedsLevel(s)
	case *Keep:
		return slices.ContainsFunc(s.Targets, target)
	case *Drop:
		return slices.ContainsFunc(s.Targets, target)
	case *Unwrap:
		return s.Label == detectedLevel || slices.ContainsFunc(s.PostFilters, filterNeedsLevel)
	}
	return false
}

func formatNeedsLevel(stage pipelineStage) bool {
	uses := func(t *logTemplate) bool {
		return slices.ContainsFunc(t.trees, func(tt logTemplateTree) bool { return templateNeedsLevel(tt.tree.Root) })
	}
	switch s := stage.(type) {
	case *lineFormatStage:
		return uses(s.tmpl)
	case *labelFormatStage:
		for _, entry := range s.entries {
			if entry.src == detectedLevel || entry.tmpl != nil && uses(entry.tmpl) {
				return true
			}
		}
	}
	return false
}

// Inspect field nodes so a quoted literal in a template never adds metadata.
func templateNeedsLevel(n parse.Node) bool {
	switch v := n.(type) {
	case *parse.FieldNode:
		return v.Ident[0] == detectedLevel
	case *parse.VariableNode:
		return len(v.Ident) > 1 && v.Ident[1] == detectedLevel
	case *parse.ListNode:
		return v != nil && slices.ContainsFunc(v.Nodes, templateNeedsLevel)
	case *parse.ActionNode:
		return templateNeedsLevel(v.Pipe)
	case *parse.PipeNode:
		return v != nil && slices.ContainsFunc(v.Cmds, func(c *parse.CommandNode) bool { return slices.ContainsFunc(c.Args, templateNeedsLevel) })
	case *parse.IfNode:
		return templateNeedsLevel(&v.BranchNode)
	case *parse.WithNode:
		return templateNeedsLevel(&v.BranchNode)
	case *parse.RangeNode:
		return templateNeedsLevel(&v.BranchNode)
	case *parse.BranchNode:
		return templateNeedsLevel(v.Pipe) || templateNeedsLevel(v.List) || templateNeedsLevel(v.ElseList)
	case *parse.TemplateNode:
		return templateNeedsLevel(v.Pipe)
	case *parse.ChainNode:
		return templateNeedsLevel(v.Node) || slices.Contains(v.Field, detectedLevel)
	}
	return false
}
