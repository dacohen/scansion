package scansion

import (
	"reflect"
)

// record is one distinct struct instance, identified by its pk within its parent.
type record struct {
	ptr      reflect.Value // *T
	children []*group      // indexed by node.children; nil until a child is seen
}

// group holds the distinct child records of one relation, in first-seen order.
type group struct {
	order []*record
	byKey map[any]*record // only used for slice relations
}

type accumulator struct {
	plan    *plan
	binding *binding
	targets []any
	root    group
	recs    []*record // per active node, the record matched in the current row
	rootPtr reflect.Value
}

// scanRows reads every row from rows into v (a pointer to a struct or a slice of
// structs). Rows are accumulated into records keyed by pk per relation, and the
// result is assembled once all rows are read.
//
// found is false when the result set was empty; callers translate that into
// their driver's own "no rows" error.
func scanRows(r Rows, v any) (found bool, err error) {
	dst := reflect.ValueOf(v)
	if dst.Kind() != reflect.Pointer || dst.IsNil() {
		return false, errBadTarget
	}
	dst = dst.Elem()
	rootType := dst.Type()
	isSlice := rootType.Kind() == reflect.Slice
	if isSlice {
		rootType = rootType.Elem()
	}
	if rootType.Kind() != reflect.Struct {
		return false, errBadTarget
	}

	p, err := getPlan(rootType, isSlice)
	if err != nil {
		return false, err
	}

	var acc *accumulator
	for r.Next() {
		if acc == nil {
			// Bind lazily so an empty result reports "no rows" rather than a column mismatch.
			names, err := r.Columns()
			if err != nil {
				return false, err
			}
			b, err := p.bind(names)
			if err != nil {
				return false, err
			}
			acc = newAccumulator(p, b)
			if !isSlice {
				// Fill the caller's struct in place so unselected fields are preserved.
				acc.rootPtr = dst.Addr()
			}
		}

		if err := r.Scan(acc.targets...); err != nil {
			return false, err
		}
		acc.addRow()
	}
	if err := r.Err(); err != nil {
		return false, err
	}
	if acc == nil {
		return false, nil
	}

	acc.build(dst, isSlice)
	return true, nil
}

func newAccumulator(p *plan, b *binding) *accumulator {
	acc := &accumulator{
		plan:    p,
		binding: b,
		targets: make([]any, len(b.cols)),
		recs:    make([]*record, len(b.active)),
	}
	for i, c := range b.cols {
		if c.marker {
			acc.targets[i] = new(any)
		} else {
			acc.targets[i] = reflect.New(c.scanType).Interface()
		}
	}
	return acc
}

func (a *accumulator) addRow() {
	for i := range a.binding.active {
		an := &a.binding.active[i]
		n := an.node

		var g *group
		if an.parent < 0 {
			g = &a.root
		} else {
			parent := a.recs[an.parent]
			if parent == nil {
				a.recs[i] = nil
				continue
			}
			if parent.children == nil {
				parent.children = make([]*group, len(n.parent.children))
			}
			g = parent.children[n.childIdx]
			if g == nil {
				g = &group{}
				parent.children[n.childIdx] = g
			}
		}

		var key any
		if an.pkCol >= 0 {
			k, isNull := keyOf(a.targets[an.pkCol])
			if isNull {
				a.recs[i] = nil
				continue
			}
			key = k
		} else if n.optional && len(an.cols) > 0 && a.allNull(an.cols) {
			a.recs[i] = nil
			continue
		}

		var rec *record
		if n.kind == reflect.Slice {
			if g.byKey == nil {
				g.byKey = make(map[any]*record)
			}
			rec = g.byKey[key]
		} else if len(g.order) > 0 {
			// Single-valued relation: the first record seen wins.
			rec = g.order[0]
		}

		if rec == nil {
			rec = a.newRecord(an, len(a.root.order) == 0 && an.parent < 0)
			g.order = append(g.order, rec)
			if g.byKey != nil {
				g.byKey[key] = rec
			}
		}
		a.recs[i] = rec
	}
}

func (a *accumulator) newRecord(an *activeNode, useRootPtr bool) *record {
	rec := &record{}
	if useRootPtr && a.rootPtr.IsValid() {
		rec.ptr = a.rootPtr
	} else {
		rec.ptr = reflect.New(an.node.typ)
	}
	val := rec.ptr.Elem()

	for _, ci := range an.cols {
		c := &a.binding.cols[ci]
		src := reflect.ValueOf(a.targets[ci]).Elem()
		if c.nullable {
			if src.IsNil() {
				continue
			}
			src = src.Elem()
		}
		val.FieldByIndex(c.field.idx).Set(src)
		if !c.reusable {
			// The record now shares memory with this target; give the driver a fresh one.
			a.targets[ci] = reflect.New(c.scanType).Interface()
		}
	}
	return rec
}

func (a *accumulator) allNull(cols []int) bool {
	for _, ci := range cols {
		v := reflect.ValueOf(a.targets[ci]).Elem()
		switch v.Kind() {
		case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map:
			if !v.IsNil() {
				return false
			}
		default:
			return false
		}
	}
	return true
}

func (a *accumulator) build(dst reflect.Value, isSlice bool) {
	root := a.plan.root
	if isSlice {
		out := reflect.MakeSlice(dst.Type(), len(a.root.order), len(a.root.order))
		for i, rec := range a.root.order {
			out.Index(i).Set(rec.finalize(root).Elem())
		}
		dst.Set(out)
		return
	}
	if len(a.root.order) > 0 {
		a.root.order[0].finalize(root) // built in place via rootPtr
	}
}

// finalize attaches accumulated children to the record's struct and returns its pointer.
func (r *record) finalize(n *node) reflect.Value {
	if r.children == nil {
		return r.ptr
	}
	val := r.ptr.Elem()
	for i, g := range r.children {
		if g == nil || len(g.order) == 0 {
			continue
		}
		child := n.children[i]
		field := val.FieldByIndex(child.fieldIdx)
		switch child.kind {
		case reflect.Slice:
			s := reflect.MakeSlice(field.Type(), len(g.order), len(g.order))
			for j, cr := range g.order {
				s.Index(j).Set(cr.finalize(child).Elem())
			}
			field.Set(s)
		case reflect.Pointer:
			field.Set(g.order[0].finalize(child))
		case reflect.Struct:
			field.Set(g.order[0].finalize(child).Elem())
		}
	}
	return r.ptr
}

// keyOf turns a scanned pk target into a map key. isNull is true for SQL NULL.
func keyOf(target any) (key any, isNull bool) {
	switch t := target.(type) {
	case *int64:
		return *t, false
	case **int64:
		if *t == nil {
			return nil, true
		}
		return **t, false
	case *int:
		return *t, false
	case **int:
		if *t == nil {
			return nil, true
		}
		return **t, false
	case *int32:
		return *t, false
	case **int32:
		if *t == nil {
			return nil, true
		}
		return **t, false
	case *string:
		return *t, false
	case **string:
		if *t == nil {
			return nil, true
		}
		return **t, false
	}

	v := reflect.ValueOf(target).Elem()
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return nil, true
		}
		v = v.Elem()
	}
	if v.Kind() == reflect.Slice && v.Type().Elem().Kind() == reflect.Uint8 {
		if v.IsNil() {
			return nil, true
		}
		return string(v.Bytes()), false
	}
	return v.Interface(), false
}
