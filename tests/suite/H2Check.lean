import H2Cases

def main : IO UInt32 := do
  let ok ← SuiteH2.run
  pure (if ok then 0 else 1)
