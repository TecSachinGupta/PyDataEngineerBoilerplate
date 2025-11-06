import os
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.base import MIMEBase
from email import encoders

MAIL_SERVER = "aaa.com"
MAIL_PORT = 0


def send_email(mail_from, mail_to, subject, message_text, file=None):
  mail_sent = False
  try:
    message = MIMEMultipart("alternative")
    message["Subject"] = subject
    message["From"] = mail_from
    message["To"] = ", ".join(mail_to)
    message.attach(MIMEText(message_text, 'html'))
    if file is not None:
      part = MIMEBase('application', "octet-stream")
      part.set_payload(open(file, "rb").read())
      encoders.encode_base64(part)
      _, tail = os.path.split(file)
      part.add_header('Content-Disposition',
                      'attachment; filename={}'.format(str(tail)))
      message.attach(part)
    print("Message is : \n", message.as_string())
    smtp = smtplib.SMTP(MAIL_SERVER, MAIL_PORT)
    smtp.sendmail(mail_from, mail_to, message.as_string())
    mail_sent = True
    smtp.quit()
  except Exception as e:
    print(e)
  return mail_sent
