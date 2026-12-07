//! Module dedicated to parsing the pgschema format for Property Graph Schemas
use std::collections::HashMap;

use pest::{iterators::Pair, Parser};
use pest_derive::Parser;
use petgraph::graph::{EdgeIndex, NodeIndex};

use crate::{
    constraints::{
        Atom, Condition, Constraint, ConstraintBuilder, ConstraintError, Operand, Part, VarId,
    },
    property_graph::{Properties, PropertyGraph},
};

/// Parser for the pgschema format
#[derive(Parser)]
#[grammar = "parsing/PropertyGraph.pest"]
pub struct PropertyGraphParser;

impl PropertyGraphParser {
    /// Converts a pgschema string to a PropertyGraph
    pub fn convert_text(&self, input: &str) -> Vec<PropertyGraph> {
        let mut res: Vec<PropertyGraph> = PropertyGraphParser::parse(Rule::schemas, input)
            .unwrap()
            .next()
            .unwrap()
            .into_inner()
            .map(|v| self.build_graph(v))
            .collect();
        res.pop();
        res
    }

    /// Builds the Property Graph from the result of parsing
    pub fn build_graph(&self, v: Pair<'_, Rule>) -> PropertyGraph {
        v.as_rule();
        let mut graph = PropertyGraph::default();
        let mut names = HashMap::new();
        let mut enames = HashMap::new();
        let mut consts = Vec::new();
        self.handle_result(v, &mut graph, &mut names, &mut enames, &mut consts);
        graph.constraints.extend(consts.into_iter().map(|v| {
            let text = v.as_str();
            self.build_constraint(v, &names, &enames)
                .unwrap_or_else(|e| panic!("Invalid constraint `{}`: {}", text, e))
        }));
        graph
    }

    /// Parses a single constraint (as written by [`Constraint::text`]) and binds it to the
    /// types of an existing schema. Used to read back the constraints stored in Neo4j.
    pub fn parse_constraint(
        &self,
        text: &str,
        graph: &PropertyGraph,
    ) -> Result<Constraint, ConstraintError> {
        let constraint = PropertyGraphParser::parse(Rule::singleConstraint, text)
            .map_err(|e| ConstraintError::Syntax(e.to_string()))?
            .next()
            .unwrap()
            .into_inner()
            .next()
            .unwrap();
        let names = graph
            .graph
            .node_indices()
            .map(|n| (graph.graph[n].name.clone(), n))
            .collect();
        let enames = graph
            .graph
            .edge_indices()
            .map(|e| (graph.graph[e].name.clone(), e))
            .collect();
        self.build_constraint(constraint, &names, &enames)
    }

    /// Extracts the labels of a node/edge
    fn extract_labels(&self, v: Pair<'_, Rule>, lst: &mut Vec<String>) {
        match v.as_rule() {
            Rule::labelSpecSet => v.into_inner().for_each(|i| self.extract_labels(i, lst)),
            Rule::labelSpec => v.into_inner().for_each(|i| self.extract_labels(i, lst)),
            Rule::label => lst.push(v.as_str().to_string()),
            _ => (),
        }
    }

    /// Extracts the properties of a node/edge
    fn extract_properties(&self, v: Pair<'_, Rule>, props: &mut HashMap<String, String>) {
        match v.as_rule() {
            Rule::propertySpec => v
                .into_inner()
                .for_each(|i| self.extract_properties(i, props)),
            Rule::properties => v
                .into_inner()
                .for_each(|i| self.extract_properties(i, props)),
            Rule::property => {
                let mut pairs = v.into_inner();
                let key = pairs.next().unwrap().as_str().to_string();
                let tpe = pairs.next().unwrap().as_str().to_string();
                props.insert(key, tpe);
            }
            _ => (),
        }
    }

    /// Extracts data for a node/edge (label and properties)
    fn extract_label_and_props(
        &self,
        v: Pair<'_, Rule>,
        labels: &mut Vec<String>,
        props: &mut HashMap<String, String>,
    ) -> bool {
        match v.as_rule() {
            Rule::labelPropertySpec => {
                for pair in v.into_inner() {
                    match pair.as_rule() {
                        Rule::labelSpecSet => self.extract_labels(pair, labels),
                        Rule::propertySpec => self.extract_properties(pair, props),
                        _ => (),
                    }
                }
                true
            }
            _ => false,
        }
    }

    /// Builds a constraint and binds it to the node and edge types of the schema being parsed.
    fn build_constraint(
        &self,
        v: Pair<'_, Rule>,
        names: &HashMap<String, NodeIndex>,
        enames: &HashMap<String, EdgeIndex>,
    ) -> Result<Constraint, ConstraintError> {
        let mut b = ConstraintBuilder::new();
        let (mut exclusive, mut mandatory, mut singleton) = (false, false, false);
        // Parts of each query: (part, outputs, matches, conditions). Outputs are `None` for a
        // scope query written without `WITHIN`.
        let mut queries = Vec::new();
        for part in v.into_inner() {
            let (kind, list) = match part.as_rule() {
                Rule::scope => (Part::Scope, part),
                Rule::descriptor => (Part::Descriptor, part),
                Rule::constraintType => {
                    match part.as_str().to_lowercase().as_str() {
                        "exclusive" => exclusive = true,
                        "mandatory" => mandatory = true,
                        "singleton" => singleton = true,
                        _ => (exclusive, mandatory, singleton) = (true, true, true),
                    }
                    continue;
                }
                _ => continue,
            };
            for query in list.into_inner() {
                let (mut outputs, mut matches, mut conditions) = (None, None, None);
                for item in query.into_inner() {
                    match item.as_rule() {
                        Rule::targetList | Rule::keyList => outputs = Some(item),
                        Rule::matches => matches = Some(item),
                        Rule::constraintWhere => conditions = item.into_inner().next(),
                        _ => (),
                    }
                }
                let n = b.start_query(kind);
                queries.push((kind, n, outputs, matches, conditions));
            }
        }
        b.set_qualifiers(exclusive, mandatory, singleton);
        // Matches first, in the order of the text: outputs and conditions can refer to variables
        // bound later in the text.
        for (part, n, _, matches, _) in queries.iter() {
            for m in matches.iter().flat_map(|m| m.clone().into_inner()) {
                let atom = self.atom(m, &mut b)?;
                b.add_atom(*part, *n, atom);
            }
        }
        for (part, n, outputs, _, conditions) in queries.into_iter() {
            match outputs {
                Some(outputs) => {
                    for o in outputs.into_inner() {
                        let o = self.operand(o, &b)?;
                        b.add_output(part, n, o)?;
                    }
                }
                None if part == Part::Scope => b.set_implicit_targets(n),
                None => (),
            }
            for c in conditions.into_iter().flat_map(|c| c.into_inner()) {
                let mut parts = c.into_inner();
                let left = self.operand(parts.next().unwrap(), &b)?;
                let op = parts.next().unwrap().as_str().to_string();
                let right = self.operand(parts.next().unwrap(), &b)?;
                b.add_condition(part, n, Condition { left, op, right });
            }
        }
        b.finish().bind(
            |name| names.get(name).copied(),
            |name| enames.get(name).copied(),
        )
    }

    /// Converts a `constraintMatch`, declaring its variables.
    fn atom(&self, m: Pair<'_, Rule>, b: &mut ConstraintBuilder) -> Result<Atom, ConstraintError> {
        let m = m.into_inner().next().unwrap();
        Ok(match m.as_rule() {
            Rule::edgeMatch => {
                let mut from = None;
                let mut var = None;
                let mut to = None;
                for part in m.into_inner() {
                    match part.as_rule() {
                        Rule::nodeMatch if from.is_none() => {
                            from = Some(self.match_var(part.into_inner().next(), false, b)?)
                        }
                        Rule::nodeMatch => {
                            to = Some(self.match_var(part.into_inner().next(), false, b)?)
                        }
                        _ => var = Some(self.match_var(Some(part), true, b)?),
                    }
                }
                let var = match var {
                    Some(var) => var,
                    None => self.match_var(None, true, b)?,
                };
                Atom::Edge {
                    var,
                    from: from.unwrap(),
                    to: to.unwrap(),
                }
            }
            _ => Atom::Node(self.match_var(m.into_inner().next(), false, b)?),
        })
    }

    /// Declares the variable of a node or edge match from its `elemSpec` (if any).
    fn match_var(
        &self,
        spec: Option<Pair<'_, Rule>>,
        edge: bool,
        b: &mut ConstraintBuilder,
    ) -> Result<VarId, ConstraintError> {
        let mut name = None;
        let mut ty = None;
        let mut labels = Vec::new();
        for part in spec.into_iter().flat_map(|s| s.into_inner()) {
            match part.as_rule() {
                Rule::constraintVar => name = Some(part.as_str()),
                Rule::elemType => {
                    for inner in part.into_inner() {
                        match inner.as_rule() {
                            Rule::typeName => ty = Some(inner.as_str()),
                            Rule::labelSpecSet => self.extract_labels(inner, &mut labels),
                            _ => (),
                        }
                    }
                }
                _ => (),
            }
        }
        b.var(name, edge, ty, labels)
    }

    /// Converts an `operand`, `constraintElem`, `constraintProp`, `constraintVar` or
    /// `constraintConstant`.
    fn operand(&self, v: Pair<'_, Rule>, b: &ConstraintBuilder) -> Result<Operand, ConstraintError> {
        match v.as_rule() {
            Rule::constraintVar => Ok(Operand::Var(b.lookup(v.as_str())?)),
            Rule::constraintProp => {
                let mut parts = v.into_inner();
                let var = b.lookup(parts.next().unwrap().as_str())?;
                Ok(Operand::Prop(var, parts.next().unwrap().as_str().to_string()))
            }
            Rule::constraintConstant => Ok(Operand::Const(v.as_str().to_string())),
            _ => self.operand(v.into_inner().next().unwrap(), b),
        }
    }

    /// From the results of parsing, populates the provided property graph and the map from node
    /// name to node index.
    fn handle_result<'a>(
        &self,
        v: Pair<'a, Rule>,
        graph: &mut PropertyGraph,
        names: &mut HashMap<String, NodeIndex>,
        enames: &mut HashMap<String, EdgeIndex>,
        consts: &mut Vec<Pair<'a, Rule>>
    ) {
        match v.as_rule() {
            Rule::createGraphType => v
                .into_inner()
                .for_each(|i| self.handle_result(i, graph, names, enames, consts)),
            Rule::graphType => v
                .into_inner()
                .for_each(|i| self.handle_result(i, graph, names, enames, consts)),
            Rule::graphTypeElements => v
                .into_inner()
                .for_each(|i| self.handle_result(i, graph, names, enames, consts)),
            Rule::elements => v
                .into_inner()
                .for_each(|i| self.handle_result(i, graph, names, enames, consts)),
            Rule::element => v
                .into_inner()
                .for_each(|i| self.handle_result(i, graph, names, enames, consts)),
            Rule::nodeType => {
                let mut pairs = v.into_inner();
                let name = pairs.next().unwrap().as_str().to_string();
                let mut labels = Vec::new();
                let mut props = HashMap::new();
                if let Some(pair) = pairs.peek() {
                    if self.extract_label_and_props(pair, &mut labels, &mut props) {
                        pairs.next().unwrap();
                    }
                }
                let data = Properties {
                    name: name.clone(),
                    map: props,
                };
                let node = graph.graph.add_node(data);
                names.insert(name, node);
                let labels: Vec<_> = labels
                    .into_iter()
                    .map(|label| graph.vertex_label.add_label(label))
                    .collect();
                for label in labels {
                    graph.vertex_label.add_label_mapping(&node, label).unwrap();
                }
            }
            Rule::edgeType => {
                let mut pairs = v.into_inner();
                let first_name = pairs
                    .next()
                    .unwrap()
                    .into_inner()
                    .next()
                    .unwrap()
                    .as_str()
                    .to_string();
                let first = names.get(&first_name).unwrap();
                let mut inner_pairs = pairs.next().unwrap().into_inner();
                let name = inner_pairs.next().unwrap().as_str().to_string();
                let mut labels = Vec::new();
                let mut props = HashMap::new();
                if let Some(pair) = inner_pairs.peek() {
                    if self.extract_label_and_props(pair, &mut labels, &mut props) {
                        inner_pairs.next().unwrap();
                    }
                }
                let last_name = pairs
                    .next()
                    .unwrap()
                    .into_inner()
                    .next()
                    .unwrap()
                    .as_str()
                    .to_string();
                let end = names.get(&last_name).unwrap();
                let data = Properties {
                    name: name.clone(),
                    map: props,
                };
                let edge = graph.graph.add_edge(*first, *end, data);
                enames.insert(name, edge);
                let labels: Vec<_> = labels
                    .into_iter()
                    .map(|label| graph.edge_label.add_label(label))
                    .collect();
                for label in labels {
                    graph.edge_label.add_label_mapping(&edge, label).unwrap();
                }
            }
            Rule::constraint => {
                consts.push(v);
            }
            _ => (),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TYPES: &str = "(a: A {k INT}), (b: B {k INT}), (:a)-[e: E & F {w INT}]->(:b)";

    fn parse(constraints: &str) -> PropertyGraph {
        let text = format!("CREATE GRAPH TYPE T {{ {}, {} }}", TYPES, constraints);
        PropertyGraphParser.convert_text(&text).remove(0)
    }

    fn canonical(constraint: &str) -> String {
        let g = parse(constraint);
        assert_eq!(g.constraints.len(), 1);
        assert!(g.constraints[0].validate(&g));
        g.constraints[0].text(&g, true)
    }

    #[test]
    fn whitespace_and_variable_names_do_not_matter() {
        let compact = canonical("FOR (x:a) MANDATORY x.k WHERE x.k = 1");
        let messy = canonical("FOR  ( node : a )\n  MANDATORY\n node . k\n WHERE   node.k  =\n 1");
        assert_eq!(compact, messy);
        assert_eq!(compact, "FOR (v0:a) MANDATORY v0.k WHERE v0.k = 1");
    }

    #[test]
    fn conjunction_of_matches() {
        let text = canonical(
            "FOR (x: a), (x)-[y: e & F]->(z) WHERE y.w > 2 AND x.k <> z.k
             SINGLETON t, t.k WITHIN (x)-[]->(t: b), (: a)-[: e]->(t)",
        );
        assert_eq!(
            text,
            "FOR (v0:a), (v0)-[v1:e&F]->(v2) WHERE v1.w > 2 AND v0.k <> v2.k SINGLETON v3, v3.k \
             WITHIN (v0)-[]->(v3:b), (:a)-[:e]->(v3)"
        );
        // The canonical text is a fixed point
        assert_eq!(canonical(&text), text);
    }

    #[test]
    fn ggd_style_constraint() {
        let g = parse(
            "FOR (x: a), (y: b) WHERE x.k <= y.k MANDATORY f WITHIN (x)-[f: e]->(y) WHERE f.w = x.k",
        );
        let c = &g.constraints[0];
        assert!(c.def.mandatory && !c.def.exclusive && !c.def.singleton);
        let facts = c.facts(&g);
        assert_eq!(facts.nodes.len(), 4);
        assert_eq!(
            facts.edges,
            vec![("DESCRIPTOR", 0, "v2".to_string(), "v0".to_string(), "v1".to_string())]
        );
        assert_eq!(facts.conditions[0], ("SCOPE", 0, 0, "<=".to_string()));
        assert_eq!(facts.terms.iter().filter(|t| t.0 == "SCOPE").count(), 2);
        assert_eq!(facts.targets, vec![(0, 0, "v0".to_string()), (0, 1, "v1".to_string())]);
        assert_eq!(facts.keys, vec![(0, 0, "v2".to_string(), String::new())]);
        assert!(facts.types.contains(&("v2".to_string(), "e".to_string())));
    }

    #[test]
    fn keyless_descriptor_query() {
        let text = canonical("FOR (x: a), (y: b) WHERE x.k = y.k MANDATORY WITHIN (x)-[: e]->(y)");
        assert_eq!(text, "FOR (v0:a), (v1:b) WHERE v0.k = v1.k MANDATORY WITHIN (v0)-[:e]->(v1)");
        assert_eq!(canonical(&text), text);
        let g = parse(&text);
        let facts = g.constraints[0].facts(&g);
        assert!(facts.keys.is_empty());
        assert_eq!(facts.edges.len(), 1);
    }

    #[test]
    fn several_queries_per_part() {
        let text = canonical(
            "FOR x WITHIN (x: a)-[g: e]->(z: b) WHERE g.w > 1; (y: b)
             IDENTIFIER x.k, y; f WITHIN (x)-[f: e]->(y) WHERE f.w = 2",
        );
        assert_eq!(
            text,
            "FOR v0 WITHIN (v0:a)-[v1:e]->(v2:b) WHERE v1.w > 1; (v3:b) EXCLUSIVE MANDATORY SINGLETON \
             v0.k, v3; v4 WITHIN (v0)-[v4:e]->(v3) WHERE v4.w = 2"
        );
        assert_eq!(canonical(&text), text);
        let g = parse(&text);
        let def = &g.constraints[0].def;
        assert_eq!((def.scope.len(), def.descriptor.len()), (2, 2));
        let facts = g.constraints[0].facts(&g);
        assert_eq!(facts.targets, vec![(0, 0, "v0".to_string()), (1, 0, "v3".to_string())]);
        assert_eq!(
            facts.keys,
            vec![
                (0, 0, "v0".to_string(), "k".to_string()),
                (0, 1, "v3".to_string(), String::new()),
                (1, 0, "v4".to_string(), String::new()),
            ]
        );
        assert!(facts.nodes.contains(&("SCOPE", 1, "v3".to_string())));
        assert!(facts.nodes.contains(&("DESCRIPTOR", 1, "v3".to_string())));
        assert_eq!(facts.conditions, vec![
            ("SCOPE", 0, 0, ">".to_string()),
            ("DESCRIPTOR", 1, 0, "=".to_string()),
        ]);
    }

    #[test]
    fn explicit_targets_equal_to_shorthand_are_not_written() {
        assert_eq!(
            canonical("FOR x WITHIN (x: a) IDENTIFIER x.k"),
            canonical("FOR (x: a) IDENTIFIER x.k")
        );
        assert_eq!(
            canonical("FOR x, f, y WITHIN (x: a)-[f: e]->(y) EXCLUSIVE f"),
            "FOR (v0:a)-[v1:e]->(v2) EXCLUSIVE v1"
        );
        // A different order of targets is a different tuple
        assert_eq!(
            canonical("FOR y, x WITHIN (x: a), (y: b) EXCLUSIVE x.k, y.k"),
            "FOR v1, v0 WITHIN (v0:a), (v1:b) EXCLUSIVE v0.k, v1.k"
        );
    }

    #[test]
    fn edge_target() {
        let g = parse("FOR f WITHIN (: a)-[f: e]->(: b) EXCLUSIVE x, y WITHIN (x)-[f]->(y)");
        let facts = g.constraints[0].facts(&g);
        assert_eq!(facts.targets, vec![(0, 0, "v1".to_string())]);
        assert_eq!(
            g.constraints[0].text(&g, false),
            "FOR (:a)-[f:e]->(:b) EXCLUSIVE x, y WITHIN (x)-[f]->(y)"
        );
    }

    #[test]
    fn old_syntax_keeps_its_identifier() {
        assert_eq!(
            canonical("FOR (x: a) SINGLETON y WITHIN (x)-[y: e & F]->()"),
            "FOR (v0:a) SINGLETON v1 WITHIN (v0)-[v1:e&F]->()"
        );
    }

    #[test]
    #[should_panic(expected = "does not appear in the pattern")]
    fn target_must_be_in_its_query() {
        parse("FOR x WITHIN (y: b); (x: a) EXCLUSIVE x.k");
    }

    #[test]
    #[should_panic]
    fn dist_is_not_supported() {
        parse("FOR (x: a), (y: b) WHERE DIST(x.k, y.k) <= 2 MANDATORY WITHIN (x)-[: e]->(y)");
    }

    #[test]
    fn several_constraints_and_identifier() {
        let g = parse("FOR (x: a) IDENTIFIER x.k, FOR (y: b) EXCLUSIVE y.k,");
        assert_eq!(g.constraints.len(), 2);
        let d = &g.constraints[0].def;
        assert!(d.exclusive && d.mandatory && d.singleton);
        assert_eq!(d.node_slots[0].props, vec!["k".to_string()]);
    }

    #[test]
    fn printed_schema_can_be_parsed_back() {
        let g = parse("FOR (x: a) SINGLETON y WITHIN (x)-[y: e & F]->()");
        let again = PropertyGraphParser.convert_text(&g.to_string()).remove(0);
        assert_eq!(again.constraints[0].text(&again, true), g.constraints[0].text(&g, true));
    }

    #[test]
    fn single_constraint_is_bound_to_existing_schema() {
        let g = parse(
            "FOR (x: a), (y: b) WHERE x.k <= y.k AND x.k <> \"a, b\" MANDATORY f \
             WITHIN (x)-[f: e & F]->(y) WHERE f.w = x.k; WITHIN (x)-[: e]->(: b)",
        );
        let mut again = parse("FOR (x: a) IDENTIFIER x.k");
        again.constraints.clear();
        for text in [g.constraints[0].text(&g, false), g.constraints[0].text(&g, true)] {
            let c = PropertyGraphParser.parse_constraint(&text, &again).unwrap();
            assert!(c.validate(&again));
            assert_eq!(c.text(&again, true), g.constraints[0].text(&g, true));
        }
        assert!(matches!(
            PropertyGraphParser.parse_constraint("FOR (x: a) MANDATORY x.k, (b: B)", &again),
            Err(ConstraintError::Syntax(_))
        ));
        assert_eq!(
            PropertyGraphParser.parse_constraint("FOR (x: missing) MANDATORY x.k", &again).err(),
            Some(ConstraintError::UnknownNodeType("missing".to_string()))
        );
    }

    #[test]
    #[should_panic(expected = "Unknown node type")]
    fn unknown_type_is_rejected() {
        parse("FOR (x: missing) MANDATORY x.k");
    }

    #[test]
    #[should_panic(expected = "not bound")]
    fn unbound_variable_is_rejected() {
        parse("FOR (x: a) MANDATORY y.k");
    }

    #[test]
    #[should_panic(expected = "two different types")]
    fn conflicting_types_are_rejected() {
        parse("FOR (x: a), (x: b) MANDATORY x.k");
    }

    #[test]
    #[should_panic]
    fn keyword_is_not_a_variable() {
        parse("FOR (FOR: a) MANDATORY FOR.k");
    }

    #[test]
    #[should_panic]
    fn types_must_precede_constraints() {
        PropertyGraphParser.convert_text(
            "CREATE GRAPH TYPE T { (a: A {k INT}), FOR (x: a) MANDATORY x.k, (b: B) }",
        );
    }
}
