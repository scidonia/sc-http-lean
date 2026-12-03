import EngineCases

def main : IO UInt32 := do
  let ok ← SuiteEngine.sessionCases
  pure (if ok then 0 else 1)
