# Pseudotest: demonstrates WFG cycle detection idea (not full e2e network)
def detect_cycle(graph):
    # graph: dict owner -> set(wait_for)
    visited, stack = set(), set()
    def dfs(u):
        visited.add(u); stack.add(u)
        for v in graph.get(u, set()):
            if v not in visited and dfs(v): return True
            if v in stack: return True
        stack.remove(u); return False
    return any(dfs(n) for n in graph)

def test_cycle_detection():
    g = {"A":{"B"}, "B":{"C"}, "C":{"A"}}  # cycle
    assert detect_cycle(g) is True
    g2 = {"A":{"B"}, "B":set()}
    assert detect_cycle(g2) is False