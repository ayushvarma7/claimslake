# Findings memo

**Synthetic data.** CMS synthetic Medicare files with injected defects, denials, replacements and voids. Nothing here describes real patients, providers or costs. Figures come from `results/analysis/` (local Spark).

**1. Paid amounts can be trusted only at claim grain.** The payment amount repeats on every claim line. Summing it over lines gives 791.9 million instead of 141.0 million for inpatient claims in the source files (`results/profile.json`). Recommendation: report paid from the claim table only.

**2. Months keep moving after they close.** For service months in 2022, the paid amount two weeks after month end differed from the latest figure by between -1.9% (January) and +9.8% (October). Four months moved by more than 2%. Recommendation: label a month preliminary until eight weeks after it ends, and watch late files, since some months still moved after week four.

**3. Voids outweigh replacements.** 12,697 replacements raised paid by 1.25 million and 4,191 voids lowered it by 7.87 million, on corrections with an accepted original (12,497 and 4,120 of them).

**4. Spend is concentrated.** Of members with any paid amount, the top 1% account for 14.6%, the top 5% for 35.8% and the top 10% for 53.6%.

**5. Readmission is 30.2% (5,693 of 18,840 stays).** This is far higher than one would expect and reflects how the synthetic data was generated. Do not quote it as a clinical rate.

**6. Denials show no pattern, as expected.** They were injected at random, so the spread between providers (2.6% to 9.9%, providers with 200 or more claims) is chance. The report shows how the view would work, not who denies more.

**7. Rejected dollars.** 14.8 million of paid amount sits on rejected claim versions. No single rule dominates: bad dates 2.77 million, conflicting records 2.75 million, discharge before admission 2.61 million. The three history-load files hold the largest amounts because they hold most of the records.

**Plan changes.** Between 2016 and 2022, 852 to 1,345 members changed drug plan each year. Drug paid per member-month was higher after the change in every year from 2017, but lower in 2016. This is observational, on synthetic data, and says nothing about the effect of a plan.

**What would change my mind:** real adjudication data with true denial reasons, and a sender who confirms how late and corrected files arrive.
