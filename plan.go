package scansion

import (
	"database/sql"
	"errors"
	"fmt"
	"net/netip"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	dbTagName       = "db"
	dbTagIgnore     = "-"
	dbTagOptionPk   = "pk"
	dbTagOptionFlat = "flat"

	scanPrefix = "scan:"
)

// fieldInfo is a column-backed ("flat") field of a struct.
type fieldInfo struct {
	name string
	idx  []int // index path within the node's struct (handles embedding)
	typ  reflect.Type
}

// node is one struct type in the target's type tree, e.g. Author, Author.books,
// Author.books.bookshelves. Built once per root type and cached.
type node struct {
	typ      reflect.Type
	path     string
	depth    int
	kind     reflect.Kind // how the parent holds it: Struct (T), Pointer (*T) or Slice ([]T)
	optional bool         // reached through a pointer or slice, so its columns may be NULL

	parent   *node
	fieldIdx []int // index path of this node's field within the parent struct
	childIdx int   // position in parent.children

	fields   map[string]fieldInfo
	pk       *fieldInfo
	children []*node
	byName   map[string]*node
}

type plan struct {
	root *node
}

var planCache sync.Map // reflect.Type (root struct) -> *plan

func getPlan(rootType reflect.Type, isSlice bool) (*plan, error) {
	key := rootType
	if isSlice {
		key = reflect.SliceOf(rootType)
	}
	if p, ok := planCache.Load(key); ok {
		return p.(*plan), nil
	}

	kind := reflect.Struct
	if isSlice {
		kind = reflect.Slice
	}
	root, err := newNode(rootType, "", 0, kind, false, nil)
	if err != nil {
		return nil, err
	}
	p, _ := planCache.LoadOrStore(key, &plan{root: root})
	return p.(*plan), nil
}

func newNode(typ reflect.Type, path string, depth int, kind reflect.Kind, optional bool, parent *node) (*node, error) {
	n := &node{
		typ:      typ,
		path:     path,
		depth:    depth,
		kind:     kind,
		optional: optional,
		parent:   parent,
		fields:   make(map[string]fieldInfo),
		byName:   make(map[string]*node),
	}
	if err := n.addFields(typ, nil); err != nil {
		return nil, err
	}
	return n, nil
}

// hasAncestor reports whether t is the type of any node above n.
func (n *node) hasAncestor(t reflect.Type) bool {
	for a := n.parent; a != nil; a = a.parent {
		if a.typ == t {
			return true
		}
	}
	return false
}

func (n *node) addFields(typ reflect.Type, idxPrefix []int) error {
	// A type that already appears among the ancestors closes a cycle (for
	// example Author -> Books -> Book.Author). Collect only its flat fields:
	// scan: directives can still resolve the path, but the plan doesn't
	// recurse any further.
	repeatedType := n.hasAncestor(n.typ)

	for i := range typ.NumField() {
		sf := typ.Field(i)
		tag := sf.Tag.Get(dbTagName)
		if tag == dbTagIgnore || (tag == "" && !sf.Anonymous) {
			continue
		}

		name, opts, _ := strings.Cut(tag, ",")
		name = strings.TrimSpace(name)
		var options []string
		for _, o := range strings.Split(opts, ",") {
			options = append(options, strings.TrimSpace(o))
		}

		idx := append(slices.Clone(idxPrefix), i)
		flat := isFlat(sf.Type) || slices.Contains(options, dbTagOptionFlat)

		if sf.Anonymous && sf.Type.Kind() == reflect.Struct && !flat {
			if err := n.addFields(sf.Type, idx); err != nil {
				return err
			}
			continue
		}
		if name == "" {
			continue
		}

		if flat {
			f := fieldInfo{name: name, idx: idx, typ: sf.Type}
			n.fields[name] = f
			if slices.Contains(options, dbTagOptionPk) {
				if n.pk != nil {
					return fmt.Errorf("%s: exactly one column must have 'pk' set", n.typ)
				}
				n.pk = &f
			}
			continue
		}

		if repeatedType {
			continue
		}

		kind := sf.Type.Kind()
		elem := sf.Type
		if kind == reflect.Slice || kind == reflect.Pointer {
			elem = elem.Elem()
		}

		childPath := name
		if n.path != "" {
			childPath = n.path + "." + name
		}

		child, err := newNode(elem, childPath, n.depth+1, kind, n.optional || kind != reflect.Struct, n)
		if err != nil {
			return err
		}
		child.fieldIdx = idx
		child.childIdx = len(n.children)
		n.children = append(n.children, child)
		n.byName[name] = child
	}
	return nil
}

// isFlat reports whether a field is scanned from a single column rather than
// treated as a nested struct.
func isFlat(t reflect.Type) bool {
	scannerType := reflect.TypeFor[sql.Scanner]()
	// Specific struct types that are scanned from a single column.
	flatTypes := []reflect.Type{
		reflect.TypeFor[time.Time](),
		reflect.TypeFor[netip.Addr](),
		reflect.TypeFor[netip.Prefix](),
		reflect.TypeFor[netip.AddrPort](),
	}

	if t.Implements(scannerType) || reflect.PointerTo(t).Implements(scannerType) {
		return true
	}
	elem := t
	if t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
		elem = t.Elem()
	}
	return elem.Kind() != reflect.Struct || slices.Contains(flatTypes, elem)
}

// column is the binding of one result-set column to a node field.
type column struct {
	marker   bool // a "scan:" boundary column
	node     *node
	field    fieldInfo
	scanType reflect.Type // type of the value the driver scans into (pointer-wrapped if nullable)
	nullable bool
	// reusable is true when the scanned value can be copied out without
	// aliasing driver-owned memory, so its scan target can be reused across rows.
	reusable bool
}

// activeNode is a node that participates in the current result set.
type activeNode struct {
	node   *node
	parent int   // index into binding.active, -1 for the root
	cols   []int // column indexes holding this node's fields
	pkCol  int   // column index of the pk, -1 if not selected
}

type binding struct {
	cols   []column
	active []activeNode // parents always precede children
}

func (p *plan) bind(colNames []string) (*binding, error) {
	b := &binding{cols: make([]column, len(colNames))}
	nodeCols := make(map[*node][]int)

	cur := p.root
	for i, name := range colNames {
		if after, ok := strings.CutPrefix(name, scanPrefix); ok {
			cur = p.root
			if after != "" {
				for _, part := range strings.Split(after, ".") {
					child, ok := cur.byName[part]
					if !ok {
						return nil, fmt.Errorf("field %s not defined in scan target", after)
					}
					cur = child
				}
			}
			b.cols[i] = column{marker: true}
			continue
		}

		f, ok := cur.fields[name]
		if !ok {
			scoped := name
			if cur.path != "" {
				scoped = cur.path + "." + name
			}
			return nil, fmt.Errorf("field %s not defined in scan target", scoped)
		}

		scanType := f.typ
		nullable := cur.optional && f.typ.Kind() != reflect.Pointer
		if nullable {
			scanType = reflect.PointerTo(scanType)
		}
		b.cols[i] = column{
			node:     cur,
			field:    f,
			scanType: scanType,
			nullable: nullable,
			reusable: isPlainValue(f.typ),
		}
		nodeCols[cur] = append(nodeCols[cur], i)
	}

	// Every node with columns, plus its ancestors, is active.
	seen := make(map[*node]bool)
	var nodes []*node
	for n := range nodeCols {
		for ; n != nil && !seen[n]; n = n.parent {
			seen[n] = true
			nodes = append(nodes, n)
		}
	}
	slices.SortStableFunc(nodes, func(a, b *node) int {
		if a.depth != b.depth {
			return a.depth - b.depth
		}
		return strings.Compare(a.path, b.path)
	})

	pos := make(map[*node]int, len(nodes))
	for i, n := range nodes {
		pos[n] = i
		an := activeNode{node: n, parent: -1, cols: nodeCols[n], pkCol: -1}
		if n.parent != nil {
			an.parent = pos[n.parent]
		}
		if n.pk != nil {
			for _, ci := range an.cols {
				if b.cols[ci].field.name == n.pk.name {
					an.pkCol = ci
				}
			}
		}
		if n.kind == reflect.Slice {
			if n.pk == nil {
				return nil, fmt.Errorf("%s: exactly one column must have 'pk' set", n.typ)
			}
			if an.pkCol < 0 {
				return nil, fmt.Errorf("pk column %q for %s must be selected", n.pk.name, displayPath(n))
			}
		}
		if an.pkCol >= 0 && !isKeyable(n.pk.typ) {
			return nil, fmt.Errorf("pk type %s of %s is not comparable", n.pk.typ, displayPath(n))
		}
		b.active = append(b.active, an)
	}

	return b, nil
}

func displayPath(n *node) string {
	if n.path == "" {
		return "root"
	}
	return n.path
}

// isPlainValue reports whether a value of type t can be copied without sharing
// memory with the original, so its scan target can be reused across rows.
func isPlainValue(t reflect.Type) bool {
	// Any type with one of these kinds, including named types like `type Status string`.
	plainKinds := []reflect.Kind{
		reflect.Bool, reflect.String,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64,
		reflect.Float32, reflect.Float64, reflect.Complex64, reflect.Complex128,
	}
	// Specific types whose kind isn't plain, but that are safe to copy.
	plainTypes := []reflect.Type{
		reflect.TypeFor[time.Time](),
		reflect.TypeFor[netip.Addr](),
		reflect.TypeFor[netip.Prefix](),
		reflect.TypeFor[netip.AddrPort](),
	}

	return slices.Contains(plainKinds, t.Kind()) || slices.Contains(plainTypes, t)
}

func isKeyable(t reflect.Type) bool {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 {
		return true
	}
	return t.Comparable()
}

var errBadTarget = errors.New("input is not a struct or slice pointer")
