"""
Healthcare Enrollment Mock Data Generator
Produces realistic parquet files for: members, plans, enrollment, groups,
premium_billing, pcp_assignment — including intentional DQ issues.
"""

import random
import uuid
from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

random.seed(42)
np.random.seed(42)

OUTPUT_DIR = Path("data/enrollment")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

N_MEMBERS = 5000
TODAY = date(2024, 6, 1)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def rand_date(start: date, end: date) -> date:
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, max(delta, 0)))


def rand_ssn():
    return f"{random.randint(100,899):03d}-{random.randint(10,99):02d}-{random.randint(1000,9999):04d}"


FIRST_NAMES_M = [
    "James","John","Robert","Michael","William","David","Richard","Joseph",
    "Thomas","Charles","Carlos","Luis","Daniel","Matthew","Anthony","Marcus",
    "Kevin","Brian","George","Edward","Raj","Wei","Dmitri","Omar","Hassan",
]
FIRST_NAMES_F = [
    "Mary","Patricia","Jennifer","Linda","Barbara","Susan","Jessica","Karen",
    "Sarah","Lisa","Maria","Nancy","Betty","Sandra","Dorothy","Ashley","Elena",
    "Fatima","Yuki","Priya","Aisha","Chen","Mei","Rosa","Ingrid",
]
LAST_NAMES = [
    "Smith","Johnson","Williams","Brown","Jones","Garcia","Miller","Davis",
    "Rodriguez","Martinez","Hernandez","Lopez","Gonzalez","Wilson","Anderson",
    "Thomas","Taylor","Moore","Jackson","Martin","Lee","Perez","Thompson",
    "White","Harris","Sanchez","Clark","Ramirez","Lewis","Robinson","Walker",
    "Young","Allen","King","Wright","Scott","Torres","Nguyen","Hill","Flores",
    "Green","Adams","Nelson","Baker","Hall","Rivera","Campbell","Mitchell",
    "Carter","Roberts","Patel","Kumar","Singh","Chen","Zhang","Kim","Park",
]

STATES = [
    "CA","TX","FL","NY","PA","IL","OH","GA","NC","MI",
    "NJ","VA","WA","AZ","MA","TN","IN","MO","MD","WI",
]

CITIES_BY_STATE = {
    "CA": ["Los Angeles","San Francisco","San Diego","Sacramento","Fresno"],
    "TX": ["Houston","Dallas","Austin","San Antonio","Fort Worth"],
    "FL": ["Miami","Orlando","Tampa","Jacksonville","Fort Lauderdale"],
    "NY": ["New York","Buffalo","Albany","Rochester","Yonkers"],
    "PA": ["Philadelphia","Pittsburgh","Allentown","Erie","Reading"],
    "IL": ["Chicago","Aurora","Rockford","Joliet","Naperville"],
    "OH": ["Columbus","Cleveland","Cincinnati","Toledo","Akron"],
    "GA": ["Atlanta","Augusta","Columbus","Macon","Savannah"],
    "NC": ["Charlotte","Raleigh","Greensboro","Durham","Winston-Salem"],
    "MI": ["Detroit","Grand Rapids","Warren","Sterling Heights","Lansing"],
    "NJ": ["Newark","Jersey City","Paterson","Elizabeth","Edison"],
    "VA": ["Virginia Beach","Norfolk","Chesapeake","Richmond","Newport News"],
    "WA": ["Seattle","Spokane","Tacoma","Vancouver","Bellevue"],
    "AZ": ["Phoenix","Tucson","Mesa","Chandler","Glendale"],
    "MA": ["Boston","Worcester","Springfield","Lowell","Cambridge"],
    "TN": ["Nashville","Memphis","Knoxville","Chattanooga","Clarksville"],
    "IN": ["Indianapolis","Fort Wayne","Evansville","South Bend","Carmel"],
    "MO": ["Kansas City","Saint Louis","Springfield","Columbia","Independence"],
    "MD": ["Baltimore","Columbia","Germantown","Silver Spring","Waldorf"],
    "WI": ["Milwaukee","Madison","Green Bay","Kenosha","Racine"],
}


def rand_address(state):
    city = random.choice(CITIES_BY_STATE.get(state, ["Springfield"]))
    street_num = random.randint(100, 9999)
    streets = ["Main St","Oak Ave","Elm St","Maple Dr","Cedar Ln","Park Blvd",
               "Washington Rd","Lake View Dr","Sunset Blvd","Forest Hill Rd"]
    return f"{street_num} {random.choice(streets)}", city


RACE_ETHNICITY = [
    "White Non-Hispanic","Black or African American","Hispanic or Latino",
    "Asian","American Indian or Alaska Native","Native Hawaiian or Pacific Islander",
    "Two or More Races","Unknown/Not Reported",
]
RACE_WEIGHTS = [0.58, 0.13, 0.18, 0.06, 0.01, 0.005, 0.02, 0.015]

LANGUAGES = ["English","Spanish","Chinese","Vietnamese","Tagalog","French",
             "Arabic","Korean","Russian","Portuguese","Other"]
LANG_WEIGHTS = [0.75, 0.13, 0.03, 0.02, 0.015, 0.01, 0.01, 0.008, 0.007, 0.005, 0.005]


# ---------------------------------------------------------------------------
# 1. GROUPS
# ---------------------------------------------------------------------------

GROUP_TYPES = ["Large Employer","Small Employer","Individual","Government","Non-Profit"]

def build_groups():
    rows = []
    for i in range(1, 201):
        gtype = random.choices(
            GROUP_TYPES,
            weights=[0.35, 0.30, 0.15, 0.12, 0.08]
        )[0]
        eff = rand_date(date(2015, 1, 1), date(2023, 6, 1))
        term = rand_date(eff + timedelta(days=365), date(2026, 12, 31)) if random.random() < 0.1 else None
        rows.append({
            "group_id": f"GRP{i:05d}",
            "group_name": f"{random.choice(LAST_NAMES)} {random.choice(['Corp','LLC','Inc','Associates','Partners','Health','Services'])}",
            "group_type": gtype,
            "sic_code": str(random.randint(1000, 9999)),
            "state": random.choice(STATES),
            "effective_date": eff,
            "termination_date": term,
            "total_employees": random.randint(2, 5000) if gtype != "Individual" else 1,
            "broker_id": f"BRK{random.randint(1,50):04d}" if random.random() > 0.2 else None,
            "created_at": pd.Timestamp(eff),
        })
    # intentional DQ: one duplicate group_id
    rows.append({**rows[0], "group_name": "DUPLICATE GROUP - DQ"})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# 2. PLANS
# ---------------------------------------------------------------------------

PLAN_TYPES = ["HMO","PPO","EPO","HDHP","POS","Medicare Advantage","Medicaid Managed Care"]
METAL_TIERS = ["Bronze","Silver","Gold","Platinum","Catastrophic","N/A"]

def build_plans():
    rows = []
    plan_counter = 1
    for ptype in PLAN_TYPES:
        n = random.randint(3, 8)
        for _ in range(n):
            metal = random.choice(METAL_TIERS) if ptype not in ["Medicare Advantage","Medicaid Managed Care"] else "N/A"
            eff = rand_date(date(2018, 1, 1), date(2022, 1, 1))
            rows.append({
                "plan_id": f"PLN{plan_counter:05d}",
                "plan_name": f"{ptype} {metal} {random.randint(100,999)}",
                "plan_type": ptype,
                "metal_tier": metal,
                "network_id": f"NET{random.randint(1,10):03d}",
                "formulary_id": f"FORM{random.randint(1,5):03d}",
                "individual_deductible": round(random.choice([0,500,1000,1500,2000,3000,5000,6000,7000]), 2),
                "family_deductible": round(random.choice([0,1000,2000,3000,4000,6000,10000,12000,14000]), 2),
                "individual_oop_max": round(random.choice([1500,3000,4000,5000,6000,7000,8000,9100]), 2),
                "family_oop_max": round(random.choice([3000,6000,8000,10000,12000,14000,18200]), 2),
                "pcp_copay": round(random.choice([0,10,15,20,25,30,40]), 2),
                "specialist_copay": round(random.choice([0,20,30,40,50,60,80]), 2),
                "effective_date": eff,
                "termination_date": rand_date(eff + timedelta(days=730), date(2026,12,31)) if random.random() < 0.15 else None,
                "rx_bin": f"{random.randint(100000,999999)}",
                "rx_pcn": f"RX{random.randint(100,999)}",
                "hios_plan_id": f"{random.randint(10000,99999)}TX{random.randint(1000,9999)}{random.randint(10,99)}" if ptype in ["HMO","PPO","EPO","HDHP"] else None,
            })
            plan_counter += 1
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# 3. MEMBERS
# ---------------------------------------------------------------------------

def build_members(groups_df):
    group_ids = groups_df["group_id"].tolist()
    rows = []
    for i in range(1, N_MEMBERS + 1):
        gender = random.choice(["M","F","U"])
        fname = random.choice(FIRST_NAMES_M if gender == "M" else FIRST_NAMES_F)
        lname = random.choice(LAST_NAMES)
        state = random.choice(STATES)
        street, city = rand_address(state)

        # age distribution: dependents ~20%, elderly ~15%, working age rest
        age_bucket = random.choices(["child","young_adult","working","elderly"],
                                    weights=[0.22, 0.12, 0.51, 0.15])[0]
        if age_bucket == "child":
            dob = rand_date(date(TODAY.year - 17, 1, 1), date(TODAY.year - 1, 12, 31))
        elif age_bucket == "young_adult":
            dob = rand_date(date(TODAY.year - 30, 1, 1), date(TODAY.year - 18, 1, 1))
        elif age_bucket == "working":
            dob = rand_date(date(TODAY.year - 64, 1, 1), date(TODAY.year - 30, 1, 1))
        else:
            dob = rand_date(date(TODAY.year - 95, 1, 1), date(TODAY.year - 65, 1, 1))

        race = random.choices(RACE_ETHNICITY, weights=RACE_WEIGHTS)[0]
        lang = random.choices(LANGUAGES, weights=LANG_WEIGHTS)[0]

        rows.append({
            "member_id": f"MBR{i:07d}",
            "subscriber_id": f"SUB{random.randint(1000000, 9999999)}",
            "ssn": rand_ssn() if random.random() > 0.05 else None,  # 5% missing SSN
            "first_name": fname,
            "middle_name": random.choice(list("ABCDEFGHJKLMNPRSTW") + [None, None, None]),
            "last_name": lname,
            "date_of_birth": dob,
            "gender": gender,
            "race_ethnicity": race,
            "preferred_language": lang,
            "address_line1": street,
            "address_line2": f"Apt {random.randint(1,999)}" if random.random() < 0.3 else None,
            "city": city,
            "state": state,
            "zip_code": f"{random.randint(10000,99999)}",
            "phone": f"{random.randint(200,999)}-{random.randint(200,999)}-{random.randint(1000,9999)}",
            "email": f"{fname.lower()}.{lname.lower()}{random.randint(1,999)}@{'gmail' if random.random()>0.3 else 'yahoo'}.com" if random.random() > 0.1 else None,
            "group_id": random.choice(group_ids),
            "relationship_code": random.choices(
                ["18","01","19","53","G8"],   # self, spouse, child, life partner, other
                weights=[0.52, 0.18, 0.24, 0.03, 0.03]
            )[0],
            "medicare_beneficiary_id": f"1{random.choice('ABCDEFGHJKLMNPQRST')}{random.randint(1000,9999)}{random.choice('ABCDEFGHJKLMNPQRST')}{random.randint(10,99)}" if age_bucket == "elderly" and random.random() > 0.1 else None,
            "medicaid_id": f"MD{random.randint(100000000,999999999)}" if random.random() < 0.08 else None,
            "created_at": pd.Timestamp(rand_date(date(2018, 1, 1), TODAY)),
            "updated_at": pd.Timestamp(TODAY),
        })

    df = pd.DataFrame(rows)

    # --- intentional DQ: ~50 exact duplicate rows ---
    dupes = df.sample(50, random_state=1).copy()
    df = pd.concat([df, dupes], ignore_index=True)

    # --- intentional DQ: ~30 members with invalid DOB (future date) ---
    bad_idx = df.sample(30, random_state=2).index
    df.loc[bad_idx, "date_of_birth"] = date(2030, 1, 1)

    return df


# ---------------------------------------------------------------------------
# 4. ENROLLMENT
# ---------------------------------------------------------------------------

def build_enrollment(members_df, plans_df, groups_df):
    member_ids = members_df["member_id"].unique().tolist()
    member_info = members_df.drop_duplicates("member_id").set_index("member_id")
    plan_ids = plans_df["plan_id"].tolist()
    cobra_plans = plans_df[plans_df["plan_type"].isin(["PPO","HMO"])]["plan_id"].tolist()
    ma_plans = plans_df[plans_df["plan_type"] == "Medicare Advantage"]["plan_id"].tolist()
    medicaid_plans = plans_df[plans_df["plan_type"] == "Medicaid Managed Care"]["plan_id"].tolist()

    # An enrollment must not start before its plan or its group existed: a
    # point-in-time join (enrollment effective_date against the plan's /
    # group's validity) would otherwise find no version and the fact row would
    # land on the dimension's Unknown row. Before this fix ~2.5k enrollments
    # pointed at plans and ~2k at groups that did not exist yet on that date.
    # pandas stores these as Timestamps; the span dates below are plain dates
    plan_eff = {p: pd.Timestamp(d).date()
                for p, d in zip(plans_df["plan_id"], plans_df["effective_date"])}
    group_eff = {g: pd.Timestamp(d).date()
                 for g, d in (groups_df.drop_duplicates("group_id")
                              .set_index("group_id")["effective_date"].items())}

    def pick_plan(candidates, on):
        """A plan from `candidates` already in effect on `on`, and the date the
        span can start (moved forward to the plan's effective_date in the rare
        case none of the candidates existed yet)."""
        live = [p for p in candidates if plan_eff[p] <= on]
        if live:
            return random.choice(live), on
        p = min(candidates, key=lambda p: plan_eff[p])
        return p, max(on, plan_eff[p])

    rows = []
    enrollment_counter = 1

    for mid in member_ids:
        if mid not in member_info.index:
            continue
        mrow = member_info.loc[mid]
        dob = mrow["date_of_birth"]
        if isinstance(dob, pd.Timestamp):
            dob = dob.date()
        elif not isinstance(dob, date):
            dob = pd.Timestamp(dob).date() if pd.notna(dob) else date(1980, 1, 1)

        age = (TODAY - dob).days // 365
        has_medicare = pd.notna(mrow.get("medicare_beneficiary_id"))
        has_medicaid = pd.notna(mrow.get("medicaid_id"))

        # Most members get 1-2 enrollment spans; some have more (churn)
        n_spans = random.choices([1, 2, 3, 4], weights=[0.55, 0.25, 0.12, 0.08])[0]

        span_start = rand_date(date(2019, 1, 1), date(2022, 6, 1))
        # coverage can't start before the member's employer group existed
        g_eff = group_eff.get(mrow.get("group_id"))
        if g_eff is not None and span_start < g_eff:
            span_start = g_eff

        for span in range(n_spans):
            eid = f"ENR{enrollment_counter:09d}"
            enrollment_counter += 1

            eff = span_start

            # Plan selection logic: only plans already in effect on `eff`
            if has_medicare and random.random() > 0.3 and ma_plans:
                plan_id, eff = pick_plan(ma_plans, eff)
                coverage_type = "Medicare Advantage"
            elif has_medicaid and random.random() > 0.4 and medicaid_plans:
                plan_id, eff = pick_plan(medicaid_plans, eff)
                coverage_type = "Medicaid"
            else:
                plan_id, eff = pick_plan(plan_ids, eff)
                coverage_type = "Commercial"

            # typical plan year
            term_days = random.choices(
                [364, 182, 90, 730],
                weights=[0.55, 0.20, 0.15, 0.10]
            )[0]
            term = eff + timedelta(days=term_days)
            if term > date(2025, 12, 31):
                term = date(2025, 12, 31)

            # Retro enrollment: transaction date after effective date
            trans_date = eff + timedelta(days=random.randint(0, 90)) if random.random() < 0.18 else eff
            is_retro = trans_date > eff

            # COBRA scenario
            is_cobra = False
            cobra_start = None
            cobra_end = None
            live_cobra = [p for p in cobra_plans if plan_eff[p] <= eff]
            if random.random() < 0.06 and live_cobra:
                is_cobra = True
                cobra_start = term
                cobra_end = cobra_start + timedelta(days=random.choice([60, 90, 180]))
                plan_id = random.choice(live_cobra)
                coverage_type = "COBRA"

            # Dependent aging out at 26
            aging_out_term = None
            if mrow.get("relationship_code") == "19":  # child
                dob_d = dob if isinstance(dob, date) and not isinstance(dob, pd.Timestamp) else (dob.date() if isinstance(dob, pd.Timestamp) else None)
                try:
                    age_26 = date(dob_d.year + 26, dob_d.month, dob_d.day) if dob_d else None
                except ValueError:
                    age_26 = date(dob_d.year + 26, dob_d.month, 28) if dob_d else None
                if age_26 and eff < age_26 <= date(2026, 12, 31):
                    aging_out_term = age_26
                    term = min(term, aging_out_term)

            # Dual eligibility: Medicare + Medicaid on same span
            dual_eligible = has_medicare and has_medicaid

            # Overlapping coverage: occasionally add a second enrollment that overlaps
            create_overlap = random.random() < 0.04 and span == 0

            rows.append({
                "enrollment_id": eid,
                "member_id": mid,
                "plan_id": plan_id,
                "group_id": mrow.get("group_id"),
                "coverage_type": coverage_type,
                "effective_date": eff,
                "termination_date": term if random.random() > 0.3 else None,  # ~30% open-ended
                "transaction_date": trans_date,
                "is_retro_enrollment": is_retro,
                "is_cobra": is_cobra,
                "cobra_start_date": cobra_start,
                "cobra_end_date": cobra_end,
                "dual_eligible": dual_eligible,
                "aging_out_term_date": aging_out_term,
                "subscriber_relationship": mrow.get("relationship_code"),
                "enrollment_source": random.choice(["EDI 834","Portal","Paper","Phone","Auto-Renew"]),
                "segment_id": f"SEG{random.randint(1,4):02d}",
                "created_at": pd.Timestamp(trans_date),
                "updated_at": pd.Timestamp(TODAY),
            })

            if create_overlap:
                # second plan overlapping same period
                eid2 = f"ENR{enrollment_counter:09d}"
                enrollment_counter += 1
                overlap_eff = eff + timedelta(days=random.randint(10, 60))
                rows.append({
                    "enrollment_id": eid2,
                    "member_id": mid,
                    "plan_id": random.choice([p for p in plan_ids if plan_eff[p] <= overlap_eff]),
                    "group_id": mrow.get("group_id"),
                    "coverage_type": "Commercial",
                    "effective_date": overlap_eff,
                    "termination_date": term,
                    "transaction_date": overlap_eff,
                    "is_retro_enrollment": False,
                    "is_cobra": False,
                    "cobra_start_date": None,
                    "cobra_end_date": None,
                    "dual_eligible": False,
                    "aging_out_term_date": None,
                    "subscriber_relationship": mrow.get("relationship_code"),
                    "enrollment_source": "EDI 834",
                    "segment_id": "SEG01",
                    "created_at": pd.Timestamp(overlap_eff),
                    "updated_at": pd.Timestamp(TODAY),
                })

            span_start = term + timedelta(days=random.randint(0, 90))
            if span_start > TODAY:
                break

    df = pd.DataFrame(rows)

    # --- intentional DQ: ~25 orphan enrollment records with no valid member ---
    orphan_members = [f"MBR_ORPHAN_{i:04d}" for i in range(25)]
    orphan_rows = []
    for om in orphan_members:
        # Only the MEMBER is the intentional orphan; its plan and group are real
        # and in effect on the date, so the orphan shows up on dim_member alone.
        o_eff = rand_date(date(2020, 1, 1), date(2023, 1, 1))
        orphan_rows.append({
            "enrollment_id": f"ENR{enrollment_counter:09d}",
            "member_id": om,
            "plan_id": random.choice([p for p in plan_ids if plan_eff[p] <= o_eff]),
            "group_id": random.choice([g for g, d in group_eff.items() if d <= o_eff]),
            "coverage_type": "Commercial",
            "effective_date": o_eff,
            "termination_date": None,
            "transaction_date": rand_date(date(2020, 1, 1), date(2023, 1, 1)),
            "is_retro_enrollment": False,
            "is_cobra": False,
            "cobra_start_date": None,
            "cobra_end_date": None,
            "dual_eligible": False,
            "aging_out_term_date": None,
            "subscriber_relationship": "18",
            "enrollment_source": "EDI 834",
            "segment_id": "SEG01",
            "created_at": pd.Timestamp(TODAY),
            "updated_at": pd.Timestamp(TODAY),
        })
        enrollment_counter += 1

    df = pd.concat([df, pd.DataFrame(orphan_rows)], ignore_index=True)

    return df


# ---------------------------------------------------------------------------
# 5. PREMIUM BILLING
# ---------------------------------------------------------------------------

RATE_BY_COVERAGE = {
    "Commercial": (350, 1800),
    "Medicare Advantage": (0, 350),
    "Medicaid": (0, 50),
    "COBRA": (500, 2200),
}

def build_premium_billing(enrollment_df, members_df):
    member_dob = members_df.set_index("member_id")["date_of_birth"].to_dict()
    rows = []
    billing_counter = 1

    for _, enr in enrollment_df.iterrows():
        mid = enr["member_id"]
        eff = enr["effective_date"]
        term = enr["termination_date"] if pd.notna(enr["termination_date"]) else date(2024, 12, 31)

        if not isinstance(eff, date):
            eff = pd.Timestamp(eff).date()
        if not isinstance(term, date):
            term = pd.Timestamp(term).date() if pd.notna(term) else date(2024, 12, 31)

        ctype = enr.get("coverage_type", "Commercial")
        lo, hi = RATE_BY_COVERAGE.get(ctype, (350, 1800))
        monthly_premium = round(random.uniform(lo, hi), 2)

        # employer typically pays a portion
        er_contrib = round(monthly_premium * random.uniform(0.0, 0.85), 2) if ctype == "Commercial" else 0.0
        ee_contrib = round(monthly_premium - er_contrib, 2)

        cur = date(eff.year, eff.month, 1)
        end_month = date(term.year, term.month, 1)

        while cur <= min(end_month, date(2024, 12, 1)):
            paid = random.random() > 0.05  # 5% unpaid
            payment_date = cur + timedelta(days=random.randint(1, 30)) if paid else None
            rows.append({
                "billing_id": f"BIL{billing_counter:010d}",
                "enrollment_id": enr["enrollment_id"],
                "member_id": mid,
                "billing_period_start": cur,
                "billing_period_end": date(cur.year, cur.month, 28),
                "premium_amount": monthly_premium,
                "employer_contribution": er_contrib,
                "employee_contribution": ee_contrib,
                "payment_status": "Paid" if paid else random.choice(["Unpaid","Pending","Waived"]),
                "payment_date": payment_date,
                "invoice_number": f"INV{random.randint(1000000,9999999)}",
                "created_at": pd.Timestamp(cur),
            })
            billing_counter += 1
            # advance month
            if cur.month == 12:
                cur = date(cur.year + 1, 1, 1)
            else:
                cur = date(cur.year, cur.month + 1, 1)

            if billing_counter > 800000:  # guard against runaway
                break

    df = pd.DataFrame(rows)

    # intentional DQ: duplicate billing rows
    dupes = df.sample(min(100, len(df)), random_state=5).copy()
    df = pd.concat([df, dupes], ignore_index=True)

    return df


# ---------------------------------------------------------------------------
# 6. PCP ASSIGNMENT
# ---------------------------------------------------------------------------

PCP_SPECIALTIES = ["Family Medicine","Internal Medicine","Pediatrics","Geriatrics","OB/GYN"]

def build_pcps(n=800):
    rows = []
    for i in range(1, n + 1):
        rows.append({
            "pcp_id": f"PCP{i:06d}",
            "npi": str(random.randint(1000000000, 1999999999)),
            "first_name": random.choice(FIRST_NAMES_M + FIRST_NAMES_F),
            "last_name": random.choice(LAST_NAMES),
            "specialty": random.choice(PCP_SPECIALTIES),
            "group_practice": f"Medical Group {random.randint(1,50)}",
            "address": f"{random.randint(100,9999)} Medical Plaza",
            "state": random.choice(STATES),
            "accepting_new_patients": random.random() > 0.2,
            "panel_capacity": random.randint(500, 2500),
        })
    return pd.DataFrame(rows)


def build_pcp_assignments(enrollment_df, members_df, pcps_df):
    hmo_epo_enrs = enrollment_df[
        enrollment_df["coverage_type"].isin(["Commercial","Medicare Advantage"])
    ].copy()

    # Only ~70% of eligible enrollments have PCP assignment
    sample = hmo_epo_enrs.sample(frac=0.70, random_state=7)

    pcp_ids = pcps_df["pcp_id"].tolist()
    rows = []
    asgn_counter = 1

    for _, enr in sample.iterrows():
        eff = enr["effective_date"]
        if not isinstance(eff, date):
            eff = pd.Timestamp(eff).date()
        rows.append({
            "assignment_id": f"PCPA{asgn_counter:08d}",
            "member_id": enr["member_id"],
            "enrollment_id": enr["enrollment_id"],
            "pcp_id": random.choice(pcp_ids),
            "effective_date": eff,
            "termination_date": enr.get("termination_date"),
            "assignment_source": random.choice(["Member Choice","Auto-Assigned","Transfer"]),
            "is_active": random.random() > 0.1,
            "created_at": pd.Timestamp(eff),
        })
        asgn_counter += 1

    df = pd.DataFrame(rows)

    # intentional DQ: some members assigned to PCP IDs that don't exist (orphan FK)
    bad_pcp_rows = []
    for i in range(40):
        if len(sample) == 0:
            break
        enr = sample.sample(1).iloc[0]
        eff = enr["effective_date"]
        if not isinstance(eff, date):
            eff = pd.Timestamp(eff).date()
        bad_pcp_rows.append({
            "assignment_id": f"PCPA{asgn_counter:08d}",
            "member_id": enr["member_id"],
            "enrollment_id": enr["enrollment_id"],
            "pcp_id": f"PCP_INVALID_{i:04d}",
            "effective_date": eff,
            "termination_date": None,
            "assignment_source": "Auto-Assigned",
            "is_active": True,
            "created_at": pd.Timestamp(eff),
        })
        asgn_counter += 1

    df = pd.concat([df, pd.DataFrame(bad_pcp_rows)], ignore_index=True)
    return df


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def write_parquet(df: pd.DataFrame, name: str):
    path = OUTPUT_DIR / f"{name}.parquet"
    # coerce date columns to proper types
    for col in df.columns:
        if "date" in col and df[col].dtype == object:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    df.to_parquet(path, index=False, engine="pyarrow")
    print(f"  wrote {path}  ({len(df):,} rows)")


def main():
    print("Building groups...")
    groups = build_groups()
    write_parquet(groups, "groups")

    print("Building plans...")
    plans = build_plans()
    write_parquet(plans, "plans")

    print("Building members...")
    members = build_members(groups)
    write_parquet(members, "members")

    print("Building enrollment...")
    enrollment = build_enrollment(members, plans, groups)
    write_parquet(enrollment, "enrollment")

    print("Building premium_billing (this may take a moment)...")
    # use a sample of enrollments to keep billing tractable
    enr_sample = enrollment.sample(frac=0.40, random_state=99)
    billing = build_premium_billing(enr_sample, members)
    write_parquet(billing, "premium_billing")

    print("Building PCPs...")
    pcps = build_pcps(800)
    write_parquet(pcps, "pcp_reference")

    print("Building pcp_assignments...")
    pcp_asgn = build_pcp_assignments(enrollment, members, pcps)
    write_parquet(pcp_asgn, "pcp_assignment")

    print("\nDone. Summary:")
    print(f"  groups          : {len(groups):>8,}")
    print(f"  plans           : {len(plans):>8,}")
    print(f"  members         : {len(members):>8,}  (incl. ~50 dupes, ~30 bad DOB)")
    print(f"  enrollment      : {len(enrollment):>8,}  (incl. ~25 orphans, overlaps, retro, COBRA)")
    print(f"  premium_billing : {len(billing):>8,}  (incl. ~100 dupes, ~5% unpaid)")
    print(f"  pcp_reference   : {len(pcps):>8,}")
    print(f"  pcp_assignment  : {len(pcp_asgn):>8,}  (incl. 40 invalid PCP FK rows)")


if __name__ == "__main__":
    main()
