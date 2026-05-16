# 🛠️ Complete Setup Guide — Zero Cost

## Prerequisites

- Python 3.10+ installed
- Google account (for Gmail, Sheets, Maps)
- n8n installed locally (`npm install -g n8n` or Docker)

---

## Step 1: Get Your FREE API Keys

### 1A. Gemini API Key (FREE — 15 req/min, 1500/day)
1. Go to https://aistudio.google.com/app/apikey
2. Click "Create API Key"
3. Copy it → paste in `.env` as `GEMINI_API_KEY`

### 1B. Google Maps API Key (FREE — $200/month credit)
1. Go to https://console.cloud.google.com
2. Create a new project (or use existing)
3. Enable **Places API** and **Geocoding API**
4. Go to Credentials → Create API Key
5. Copy it → paste in `.env` as `GOOGLE_MAPS_API_KEY`
6. **Enable billing** (required but $200 free credit covers ~6000 calls/month)

### 1C. Gmail App Password (FREE — 500 emails/day)
1. Go to https://myaccount.google.com/security
2. Enable **2-Step Verification** (required)
3. Go to App Passwords → Create new → select "Mail"
4. Copy 16-character password → paste in `.env` as `GMAIL_APP_PASSWORD`
5. Set `GMAIL_ADDRESS` to your Gmail address

### 1D. Google Sheets API (FREE)
1. In Google Cloud Console → Enable **Google Sheets API**
2. Create a **Service Account** → download JSON key
3. Save as `credentials.json` in project root
4. Create a Google Sheet with these columns (row 1 headers):

```text
row_number | business_name | location | category | status | address | phone | website | email | rating | review_count | types | social_links | whatsapp_link | strengths | weaknesses | value_prop | tone | email_subject | email_body | whatsapp | instagram_dm | facebook_dm | linkedin_message | email_count_today | email_sent | email_error | analysis_raw | error_message
```

*Note on columns:* `email_count_today` is used to track your 480/day email limit. `analysis_raw` holds JSON parse failures.

5. Share the Sheet with your service account email
6. Copy Sheet ID from URL → paste in `.env` as `GOOGLE_SHEET_ID`

---

## Step 2: Install & Configure

```bash
# Clone/navigate to project
cd Automation--Workflow

# Create virtual environment
python -m venv venv
venv\Scripts\activate        # Windows
# source venv/bin/activate   # Mac/Linux

# Install dependencies
pip install -r requirements.txt

# Copy env template
copy .env.example .env       # Windows
# cp .env.example .env       # Mac/Linux

# Edit .env with your real API keys
notepad .env
```

---

## Step 3: Start the Python API

```bash
python main.py
```

You should see:
```
🚀 Starting Lead-Finder API on 0.0.0.0:8000
INFO: Uvicorn running on http://0.0.0.0:8000
```

Test it: open http://localhost:8000/docs in your browser.

---

## Step 4: Set Up n8n

### Option A: Run Locally (FREE, unlimited)
```bash
npx n8n
```
Opens at http://localhost:5678

### Option B: Docker
```bash
docker run -d --name n8n -p 5678:5678 n8nio/n8n
```

### Import the Workflow
1. Open n8n → Settings → Import from File
2. Select `n8n/workflow.json`
3. Configure Google Sheets credentials in n8n
4. Set environment variable `GOOGLE_SHEET_ID` in n8n Settings
5. Activate the workflow

---

## Step 5: Add Leads & Watch It Run

1. Open your Google Sheet
2. Add rows with: `business_name`, `location`, `category`, `status = new`, and set `email_count_today = 0` (or your current daily usage)
3. Wait for the n8n trigger (runs every 5 min, processes up to 10 rows per run)
4. Watch columns fill automatically!

### Status Lifecycle:
- `new` → Picked up by n8n
- `enriched` → Google Maps + Web Scraper finished
- `analyzed` → Gemini analysis finished
- `messages_ready` → Gemini outreach generation finished
- `sent` (or `email_failed`) → Gmail SMTP finished

---

## Free Tier Limits Summary

| Service            | Free Limit            | Daily Safe Budget |
|--------------------|-----------------------|-------------------|
| Gemini API         | 1,500 req/day         | ~375 businesses   |
| Google Maps        | $200/month ≈ 6K calls | 200 calls/day     |
| Gmail SMTP         | 500 emails/day        | 500 emails        |
| n8n (local)        | Unlimited             | Unlimited         |
| Web Scraping       | Unlimited             | Be polite (1.5s)  |

---

## Troubleshooting

| Problem | Solution |
|---------|----------|
| `GEMINI_API_KEY not set` | Check `.env` file exists and has the key |
| `Gmail auth failed` | Use App Password, not regular password |
| `Maps: No results` | Try more specific search query |
| `429 Too Many Requests` | Rate limiter should handle this; increase delay |
| `Scraper returns nothing` | Some sites block scraping; email = "Not found" |
