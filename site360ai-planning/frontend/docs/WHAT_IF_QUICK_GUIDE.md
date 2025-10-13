# What-If Analysis - Quick Developer Guide

## 🚀 Quick Start

### Using in Your Component

```typescript
import { runOptimizationFromHistory } from '@/api/client';

// Rerun exact constraints
const rerun = async (runId: number) => {
  const result = await runOptimizationFromHistory(runId);
  console.log('Portfolios:', result.portfolios);
};

// Rerun with overrides
const rerunWithChanges = async (runId: number) => {
  const result = await runOptimizationFromHistory(runId, {
    max_cost_per_patient: 70000,
    max_timeline_months: 24
  });
};
```

---

## 📦 Components Available

### 1. LoadFromHistoryModal
```typescript
import LoadFromHistoryModal from '@/components/LoadFromHistoryModal';

<LoadFromHistoryModal
  show={showModal}
  onHide={() => setShowModal(false)}
  onLoadConstraints={(constraints, runId) => {
    // Do something with loaded constraints
    console.log('Loaded from run:', runId);
  }}
/>
```

### 2. ConstraintsPanel (Updated)
```typescript
import ConstraintsPanel from '@/components/ConstraintsPanel';

<ConstraintsPanel
  onRunOptimization={handleOptimization}
  isOptimizing={false}
  initialConstraints={{
    constraints: { max_cost_per_patient: 60000, ... },
    fromRunId: 5
  }}
/>
```

---

## 🔌 API Methods

### Phase 2 (Recommended for New Code)
```typescript
// Exact rerun
await runOptimizationFromHistory(runId);

// With overrides
await runOptimizationFromHistory(runId, {
  max_cost_per_patient: 65000
});
```

### Phase 1 (Legacy Support)
```typescript
await runOptimization({
  from_run_id: 5,
  max_cost_per_patient: 65000
});
```

---

## 🔄 State Management Pattern

### Cross-Page Data Transfer
```typescript
// Page A: Store data
localStorage.setItem('loadedConstraints', JSON.stringify({
  constraints: {...},
  fromRunId: 5
}));
router.push('/destination');

// Page B: Retrieve data
useEffect(() => {
  const data = localStorage.getItem('loadedConstraints');
  if (data) {
    const parsed = JSON.parse(data);
    // Use data
    localStorage.removeItem('loadedConstraints'); // Clean up
  }
}, []);
```

---

## 🎨 UI Patterns

### Info Banner
```typescript
{loadedFromRunId && (
  <Alert variant="info" dismissible onClose={handleClear}>
    <strong>Loaded from Run #{loadedFromRunId}</strong>
  </Alert>
)}
```

### Action Buttons
```typescript
<Button onClick={() => handleRerunExact(runId)} color="success">
  <PlayArrow /> Rerun Exact
</Button>

<Button onClick={() => handleRerunWithChanges(runId)} color="primary">
  <Edit /> Rerun with Changes
</Button>
```

---

## 🧪 Testing Your Integration

```typescript
// Mock for tests
jest.mock('@/api/client', () => ({
  runOptimizationFromHistory: jest.fn().mockResolvedValue({
    portfolios: [/* mock data */]
  })
}));
```

---

## 📝 Common Patterns

### Load Constraints on Component Mount
```typescript
useEffect(() => {
  if (initialConstraints) {
    setMaxCost(initialConstraints.constraints.max_cost_per_patient);
    // ... set other fields
  }
}, [initialConstraints]);
```

### Conditional Rendering
```typescript
{loadedFromRunId && (
  <Badge>From Run #{loadedFromRunId}</Badge>
)}
```

### Error Handling
```typescript
try {
  await runOptimizationFromHistory(runId);
} catch (err) {
  enqueueSnackbar(err.message, { variant: 'error' });
}
```

---

## 🔍 Debugging

```typescript
// Enable debug logs
localStorage.setItem('debug', 'true');

// Check what's in localStorage
console.log(localStorage.getItem('loadedConstraints'));

// API call tracing
console.log('Calling API with:', { runId, overrides });
```

---

## 💡 Tips

1. **Always clean up localStorage** after use
2. **Use Phase 2 API** for new features
3. **Provide loading states** for better UX
4. **Handle errors gracefully** with user-friendly messages
5. **Test cross-page navigation** thoroughly

---

## 📚 Full Documentation

See `WHAT_IF_UI_IMPLEMENTATION.md` for complete details.
