# What-If Analysis - User Guide

## 🎯 What Can You Do?

**Load and reuse constraints from previous optimization runs!**

Instead of manually copying values from past runs, you can:
1. ✅ Load entire constraint sets with one click
2. ✅ Rerun optimizations exactly as before
3. ✅ Modify specific values and rerun (what-if scenarios)
4. ✅ Use past runs as templates

---

## 🚀 Three Ways to Use It

### Method 1: Quick Rerun (Fastest!)
**When:** You want to rerun with exact same constraints

**Steps:**
1. Go to **History** page (top-right button)
2. Find your optimization run
3. Click the **green Play button** (▶️)
4. Done! Optimization runs automatically

**Time:** 2 clicks, ~2 seconds

---

### Method 2: Rerun with Changes
**When:** You want to modify some constraints before rerunning

**Steps:**
1. Go to **History** page
2. Find your optimization run
3. Click the **blue Edit button** (✏️)
4. You'll be redirected to home page
5. Constraints are automatically filled in
6. Modify any values you want
7. Click "Run Optimization"

**Time:** 3 clicks + editing, ~30 seconds

---

### Method 3: Browse History First
**When:** You want to review constraints before loading

**Steps:**
1. On **Home** page
2. Click **"Load from History"** button (in Constraints Panel)
3. Modal opens showing all past runs
4. Click on a run to see its details
5. Review the constraints
6. Click "Load Constraints"
7. Modify values if needed
8. Click "Run Optimization"

**Time:** 4 clicks + review, ~45 seconds

---

## 📍 Where to Find the Buttons

### Home Page
```
┌─────────────────────────┐
│ Optimization Constraints │
├─────────────────────────┤
│ [Load from History] 🕐  │  ← Click here!
│                         │
│ Max Cost: [slider]      │
│ Max Timeline: [slider]  │
│ ...                     │
└─────────────────────────┘
```

### History Page
```
┌────┬──────────┬──────┬─────────────────────┐
│ ID │ Date     │ ...  │ Actions             │
├────┼──────────┼──────┼─────────────────────┤
│ 5  │ Oct 6... │ ...  │ ▶️ ✏️ 👁️ 🗑️        │
└────┴──────────┴──────┴─────────────────────┘
         Rerun Exact ↑  ↑ Rerun w/ Changes
```

---

## 💡 Use Cases

### Case 1: Daily Baseline
"I run the same optimization every day for monitoring."

**Solution:** Use Method 1 (Quick Rerun)
- Click ▶️ on yesterday's run
- 2 seconds to start

### Case 2: Budget Exploration
"I want to test different budget levels."

**Solution:** Use Method 2 (Rerun with Changes)
- Start with $50K run
- Rerun with $55K → Rerun with $60K → etc.
- Compare results

### Case 3: Project Templates
"I have 3 standard configurations: Conservative, Aggressive, Balanced."

**Solution:** Use Method 3 (Browse History)
- Save one run of each type
- Later, load the template you need
- Modify if required

### Case 4: What-If Scenarios
"What happens if I increase diversity by 10%?"

**Solution:** Use Method 2 (Rerun with Changes)
- Load recent run
- Adjust diversity_score by +0.10
- Run and compare

---

## 🎨 Visual Indicators

### When Constraints Are Loaded
You'll see a blue info box:

```
ℹ️  Loaded from Run #5
    Modify values below to override specific constraints
    [×]  ← Click to clear
```

### Modal Layout
```
┌──────────────────────────────────────────┐
│ Load Constraints from History            │
├──────────────────────────────────────────┤
│                                          │
│  Past Runs     │  Constraint Details    │
│  ─────────────┼──────────────────────   │
│  □ Run #5     │  Run ID: 5              │
│  ☑ Run #4     │  Max Cost: $55,000      │
│  □ Run #3     │  Timeline: 28 months    │
│  □ Run #2     │  Diversity: 0.15        │
│  □ Run #1     │  ...                    │
│               │                          │
│               │  [Load Constraints]      │
└──────────────────────────────────────────┘
```

---

## ⚠️ Important Notes

### After Loading
- ✅ All constraint values are pre-filled
- ✅ You can modify any value
- ✅ Changes override the loaded values
- ✅ Original run is NOT modified

### What Gets Loaded
- Max Cost Per Patient
- Max Timeline (months)
- Min Diversity Score
- Max Quality Risk Percentile
- Target Enrollment
- Region Requirements (if any)
- Required Countries (if any)

### What Doesn't Get Loaded
- The actual sites selected (those are results, not constraints)
- The optimization results
- The strategies generated

---

## 🔍 Tips & Tricks

### Tip 1: Name Your Runs
In the future, you'll be able to name runs. For now, use the description field or remember run IDs.

### Tip 2: Favorite Runs
Keep track of your "template" run IDs (e.g., Run #100 = Conservative).

### Tip 3: Compare Results
Use the History page to compare multiple runs side-by-side.

### Tip 4: Iterative Refinement
```
Base Run (ID: 10)
  ↓ tweak cost
Run 11
  ↓ tweak timeline
Run 12
  ↓ tweak diversity
Run 13 ← Best result!
```

### Tip 5: A/B Testing
```
Base Configuration (Run 20)
    ↓           ↓
Test A       Test B
(Run 21)    (Run 22)
```

---

## ❓ FAQ

**Q: Can I load from any previous run?**  
A: Yes! All past optimizations are available.

**Q: Does loading modify the original run?**  
A: No! The original run stays unchanged.

**Q: Can I load from one run and modify before running?**  
A: Absolutely! That's the "Rerun with Changes" workflow.

**Q: What if I accidentally load the wrong run?**  
A: Just click the [×] on the info banner to clear, or load a different run.

**Q: Can I save commonly-used constraint sets?**  
A: Not yet, but Phase 3 will add "Named Presets" feature!

**Q: Is there a limit to how many runs I can store?**  
A: No limit! All runs are saved in the database.

---

## 🆘 Troubleshooting

**Problem:** "Load from History" button doesn't work  
**Solution:** Check if you have any past optimization runs. If not, run one first!

**Problem:** Modal shows "No optimization runs found"  
**Solution:** You need to run at least one optimization before you can load from history.

**Problem:** Constraints not loading properly  
**Solution:** Try refreshing the page or clearing browser cache.

**Problem:** Can't find a specific run  
**Solution:** Runs are sorted by date. Scroll through the list in the modal.

---

## 📞 Need Help?

- Check the **detailed documentation**: `WHAT_IF_UI_IMPLEMENTATION.md`
- View **API docs**: http://localhost:8000/api/docs
- Contact your development team

---

## 🎉 Enjoy Your New Workflow!

**Before What-If Analysis:**
- ❌ Manual copying of values
- ❌ Risk of typos
- ❌ Time-consuming setup
- ❌ Hard to reproduce

**After What-If Analysis:**
- ✅ One-click loading
- ✅ No manual copying
- ✅ Fast iterations
- ✅ Perfect reproducibility

**Happy optimizing! 🚀**
