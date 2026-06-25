import telebot

# သင့်ရဲ့ Telegram အချက်အလက်များ
BOT_TOKEN = "8988227884:AAG_JfhQXQievQVzOVgHrQDOb8L6zni4qbo"
bot = telebot.TeleBot(BOT_TOKEN)

# User က /start လို့ ရိုက်လိုက်ရင် Auto Reply ပြန်မည့်အပိုင်း
@bot.message_handler(commands=['start'])
def send_welcome(message):
    # Airflow မပါဘဲ တိုက်ရိုက်ပို့မယ့် စာသား
    welcome_text = "Hello Senior Bro! 🚀 ဒါက Airflow မပါဘဲ Python နဲ့ တိုက်ရိုက် ပို့လိုက်တဲ့စာ ဖြစ်ပါတယ်ဗျာ။"
    
    # User ဆီကို စာပြန်ပို့ခြင်း
    bot.reply_to(message, welcome_text)
    print("🎉 အောင်မြင်ပါပြီ! Telegram ထဲကို စာဝင်သွားပါပြီဗျာ။")

# ဘော့တ်ကို စတင်မောင်းနှင်ပြီး အမြဲတမ်း စောင့်နားထောင်ခိုင်းခြင်း
print("Bot is running and listening for messages... (ဘော့တ် စတင်အလုပ်လုပ်နေပါပြီ...)")
bot.infinity_polling()