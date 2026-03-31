# CSE 138 Assigment 3:

## Members:
Graham Klingler
Levi Laden
Akhil Datla
Cynthia He

## Contributions:

Graham: For this project, I handled the view change updates within the Server class. This allows the nodes to
dynamically react to view changes, whether that be adding or dropping nodes. I also ran and modified the hw3
tests written and uploaded to the class Discord by Maz. The modifications consisted of changing the broadcast
method to handle broadcasting a new view to more nodes than just the nodes within that new view, allowing
removed nodes to recognize that they were no longer in the view.

Levi: I designed and implemented the structure of our causally consistent kvs using vector clocks. I handled causual consistency with a combination of vector clocks and timestamps which were passed as the causal metadata. Then, using these data structures, I implemented initial versions of clock manipulation and comparison functions as well as VIEW, PUT, and GET endpoints. 

Akhil: Added to Levi's code to replicate kvs to all nodes in the view. Improved and finalized the implementation of PUT and GET endpoints to allign with the assignment description. Created more clock manipulation and comparison functions to handle concurrent PUTs and GETs to the kvs. 

Cynthia:


