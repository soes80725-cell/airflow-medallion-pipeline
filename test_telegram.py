import requests

# ⚠️ သင့်ရဲ့ Telegram အချက်အလက်များကို ဒီနေရာမှာ အစားထိုးပါ
TELEGRAM_TOKEN = '8988227884:AAG_JfhQXQievQVzOVgHrQDOb8L6zni4qbo'
CHAT_ID = '5310608311'

def send_test_message():
    message = "Hello Senior Bro! 🚀 ဒါက Airflow မပါဘဲ Python နဲ့ တိုက်ရိုက် ပို့လိုက်တဲ့စာ ဖြစ်ပါတယ်ဗျာ။"
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    
    payload = {
        'chat_id': CHAT_ID,
        'text': message
    }
    
    print("စာပို့ဖို့ ကြိုးစားနေပါတယ်...")
    response = requests.post(url, json=payload)
    
    if response.status_code == 200:
        print("🎉 အောင်မြင်ပါပြီ! Telegram ထဲကို စာဝင်သွားပါပြီဗျာ။")
    else:
        print(f"❌ မအောင်မြင်ပါဘူး။ Error: {response.text}")

# ကုဒ်ကို စတင်မောင်းနှင်ခြင်း
send_test_message()