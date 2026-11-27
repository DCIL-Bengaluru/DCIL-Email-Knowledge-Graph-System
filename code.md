
DCIL KG Local

 3.0 

OAS 3.1

/openapi.json
auth
POST
/auth/register
Register
POST
/auth/login
Login
Parameters

No parameters
Request body

{
  "username": "admin",
  "password": "admin123"
}
Responses
Curl

curl -X 'POST' \
  'http://localhost:8000/auth/login' \
  -H 'accept: application/json' \
  -H 'Content-Type: application/json' \
  -d '{
  "username": "admin",
  "password": "admin123"
}'

Request URL

http://localhost:8000/auth/login

Server response
Code	Details
200	
Response body

{
  "token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiI2MmJiNWQxNC0zYzdkLTQ2NDktOWYwNC0zYmY0MDRkYzQzNWQiLCJ1c2VybmFtZSI6ImFkbWluIiwiZXhwIjoxNzc3MDYzMTk5LCJpYXQiOjE3NzcwMjcxOTl9.kFAQ6OPrraHMjoLQmDj9oPxI0n1aNP0QFslMwuGiNBo",
  "user": {
    "id": "62bb5d14-3c7d-4649-9f04-3bf404dc435d",
    "username": "admin",
    "email": "admin@dcil.local",
    "agent_url": "http://localhost:7000"
  }
}

Response headers

 access-control-allow-origin: *  content-length: 360  content-type: application/json  date: Fri,24 Apr 2026 10:39:59 GMT  server: uvicorn 

Responses
Code	Description	Links
200	

Successful Response
Media type
Controls Accept header.

"string"

	No links
422	

Validation Error
Media type

{
  "detail": [
    {
      "loc": [
        "string",
        0
      ],
      "msg": "string",
      "type": "string",
      "input": "string",
      "ctx": {}
    }
  ]
}

	No links
GET
/auth/me
Me
default
GET
/health
Health
GET
/projects
List Projects
POST
/projects
Create Project
DELETE
/projects/{pid}
Delete Project
POST
/projects/{pid}/emails/batch
Add Emails
POST
/projects/{pid}/attachments/store
Store Attachments
POST
/projects/{pid}/ingest-from-folder
Ingest From Folder
POST
/projects/{pid}/preview-folder
Preview Folder
POST
/projects/{pid}/generate
Generate
GET
/projects/{pid}/status
Status
GET
/projects/{pid}/graph
Graph
GET
/projects/{pid}/stats
Project Stats
GET
/projects/{pid}/email/{eid}/attachment/{filename}
Get Attachment File
GET
/projects/{pid}/emails
List Project Emails
GET
/projects/{pid}/owner
Get Project Owner
GET
/projects/{pid}/email/{eid}
Get Email Detail
POST
/projects/{pid}/chat
Chat
Parameters
Name	Description
pid *
string
(path)
	
Request body

{
  "question": "Who are the DCIL team members mentioned across these emails? List their names and email addresses.",
  "history": []
}
Responses
Curl

curl -X 'POST' \
  'http://localhost:8000/projects/80987298-39aa-451c-b420-159c64863aaa/chat' \
  -H 'accept: application/json' \
  -H 'Authorization: Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiI2MmJiNWQxNC0zYzdkLTQ2NDktOWYwNC0zYmY0MDRkYzQzNWQiLCJ1c2VybmFtZSI6ImFkbWluIiwiZXhwIjoxNzc3MDYzMTk5LCJpYXQiOjE3NzcwMjcxOTl9.kFAQ6OPrraHMjoLQmDj9oPxI0n1aNP0QFslMwuGiNBo' \
  -H 'Content-Type: application/json' \
  -d '{
  "question": "Who are the DCIL team members mentioned across these emails? List their names and email addresses.",
  "history": []
}'

Request URL

http://localhost:8000/projects/80987298-39aa-451c-b420-159c64863aaa/chat

Server response
Code	Details
200	
Response body

{
  "answer": "Based on the provided evidence, here is a list of DCIL team members mentioned across the emails, along with their names and email addresses:\n\n- **Illán Paniagua Serrano**  \n  Email: ips@inesingenieros.com  \n\n- **Veena**  \n  Email: sveena@datacollectionindia.co.in  \n\n- **Yon Marcuerquiaga**  \n  Email: yon.marcuerquiaga@datacollectionindia.co.in  \n\n- **Sadhana**  \n  Email: sadhana@datacollectionindia.co.in  \n\n- **Ramaswamy Nagaraja**  \n  Email: nramaswamy@datacollectionindia.co.in  \n\n- **Nara**  \n  Email: nara@datacollectionindia.co.in  \n\n- **RPriyanka**  \n  Email: rpriyanka@datacollectionindia.co.in",
  "history": [
    {
      "role": "user",
      "content": "Who are the DCIL team members mentioned across these emails? List their names and email addresses."
    },
    {
      "role": "assistant",
      "content": "Based on the provided evidence, here is a list of DCIL team members mentioned across the emails, along with their names and email addresses:\n\n- **Illán Paniagua Serrano**  \n  Email: ips@inesingenieros.com  \n\n- **Veena**  \n  Email: sveena@datacollectionindia.co.in  \n\n- **Yon Marcuerquiaga**  \n  Email: yon.marcuerquiaga@datacollectionindia.co.in  \n\n- **Sadhana**  \n  Email: sadhana@datacollectionindia.co.in  \n\n- **Ramaswamy Nagaraja**  \n  Email: nramaswamy@datacollectionindia.co.in  \n\n- **Nara**  \n  Email: nara@datacollectionindia.co.in  \n\n- **RPriyanka**  \n  Email: rpriyanka@datacollectionindia.co.in"
    }
  ],
  "sources": [
    {
      "id": "8becb885-ab28-5423-ac52-35f29b90b624",
      "subject": "RE: INES_Query_Document_1_17Mar2026",
      "sender_name": "Illan Paniagua Serrano",
      "sender_email": "ips@inesingenieros.com",
      "date": "2026-03-17",
      "body_preview": "Confirmation of receipt of queries and request for clarification on GeoPackage submission and extraction methodology.",
      "email_type": "update"
    },
    {
      "id": "4cd78aae-4357-5853-8cbc-c2ca7ad2bd37",
      "subject": "RE: segmented point cloud sample file",
      "sender_name": "Illan Paniagua Serrano",
      "sender_email": "ips@inesingenieros.com",
      "date": "2026-03-24",
      "body_preview": "Feedback on segmented point cloud sample files with identified issues needing correction.",
      "email_type": "feedback"
    }
  ]
}

Response headers

 access-control-allow-origin: *  content-length: 2128  content-type: application/json  date: Fri,24 Apr 2026 11:35:08 GMT  server: uvicorn 

Responses
Code	Description	Links
200	

Successful Response
Media type
Controls Accept header.

"string"

	No links
422	

Validation Error
Media type

{
  "detail": [
    {
      "loc": [
        "string",
        0
      ],
      "msg": "string",
      "type": "string",
      "input": "string",
      "ctx": {}
    }
  ]
}

	No links
GET
/projects/{pid}/chat/stream
Chat Stream
GET
/pst/support
Pst Support
POST
/projects/{pid}/upload-pst
Upload Pst
GET
/projects/{pid}/pst-status
Pst Status
Schemas
object
object
object
object
object
object
object
object
object
object
object
object
object

